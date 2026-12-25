//! The control plane's log, replicated: `control::State` on every node, changed by `Command`s
//! that a majority of the nodes hold on disk before any is applied. The protocol is Raft as
//! `openraft` 0.10.1 implements it (results/control.md says why that library); this module is
//! what the library asks an application for, and what a node asks of the log:
//!
//! - `Log`: a node's durable log and vote, backed by `redb` (`state.redb`).
//! - `Machine`: `State` applied in log order, and its snapshots, in the same `redb` store.
//! - `Peer`: the library's calls to another node, each a message over the node's `Wire`.
//! - `Consensus`: propose a command, confirm this node's copy (KeyLease).
//!
//! Invariants, as for a stream's log:
//! - **An answer means durable.** Every vote, entry, truncation, purge, and snapshot commits an
//!   ACID `redb` transaction (`Durability::Immediate`, synced to disk) before the node answers.
//! - **Formats are versioned**: `FORMAT` in the `meta` table (format 1 `log`/`snapshot` files
//!   are refused loudly), `WIRE` before a message.
//!
//! The voters are a fixed set (`voter_set`: three by default, spread across the failure
//! domains), named by the log's first entry at the cluster's first start; every other node of
//! the list is a learner, which the leader adds (`Consensus::reconcile`): it holds and applies
//! the log and counts toward no quorum. From then on the log says who votes, not the config:
//! an operator promotes a learner, demotes a voter, or replaces a dead voter
//! (`Consensus::change`), one voter at a time (the Voters model, crates/models/src/voters.rs), and
//! with `replace_voters_after_ms` the leader replaces one that is gone (`Consensus::replace_voter`).
//! A node that finds its directory empty is not a voter until a leader has seen it hold the log
//! and promoted it again (WipedVoter, `Consensus::settle` and `Consensus::rejoin_local`), unless
//! every other node is as new as it is: then the cluster starts for the first time.

use crate::control::{Command, Edition, Level, PlaneOf, StateOf, Tenancy};
use anyhow::{Context, bail};
use bytes::Bytes;
use futures::future::BoxFuture;
use futures::{Stream, StreamExt};
use openraft::alias::{EntryOf, LogIdOf, SnapshotMetaOf, SnapshotOf, StoredMembershipOf, VoteOf};
use openraft::entry::RaftEntry;
use openraft::errors::{
    ClientWriteError, RPCError, RaftError, ReplicationClosed, StreamingError, Unreachable,
};
use openraft::network::{RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::{
    AppendEntriesRequest, AppendResult, ReadPolicy, SnapshotResponse, StreamAppendError,
    StreamAppendResult, TransferLeaderRequest, TransferLeaderResponse, VoteRequest, VoteResponse,
};
use openraft::storage::{
    EntryResponder, IOFlushed, LogState, RaftLogReader, RaftLogStorage, RaftSnapshotBuilder,
    RaftStateMachine, Snapshot, SnapshotMeta,
};
use openraft::{
    ChangeMembers, EntryPayload, OptionalSend, Raft, SnapshotPolicy, StoredMembership, TryAsRef,
};
use parking_lot::Mutex;
use redb::{ReadableDatabase, ReadableTable, TableDefinition};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// The format of the control-plane store (`state.redb`), stored in `meta["format"]`.
/// (1: custom framed `log` and `snapshot` files, refused loudly. 3: a store marked
/// `meta["rejoin"]`, the node found its directory empty and is no voter yet; a node of format
/// 2 refuses it rather than start it as a voter. 4: a store whose log has made a node a
/// learner of a fixed voter set (`meta["learners"]`): a node of format 3 would take every node
/// of its config for a voter, and count a learner's answer toward a rejoin's half
/// (`told`); it refuses the store instead. Every other store is format 2, which all three
/// read, so a node of a cluster where every node votes can be rolled back.)
pub const FORMAT: u8 = 4;
/// The format of a message between nodes: its first byte. (2: a snapshot's state follows
/// its message as it is, where 1 had it inside, a JSON array of numbers four times its size.
/// 3: `Probe`, `Rejoin` and `Clear`. 4: `Transfer`. 5: `Change`, and a probe's answer names
/// the answerer's voters.)
pub const WIRE: u8 = 5;
// (a snapshot's message is a frame: the largest state, and room for the rest of it)
const _: () = assert!(crate::control::MAX_STATE_BYTES + (1 << 20) <= crate::proto::MAX_FRAME_BYTES);

const META: TableDefinition<&str, &[u8]> = TableDefinition::new("meta");
const ENTRIES: TableDefinition<u64, &[u8]> = TableDefinition::new("entries");

/// A snapshot of the state is taken every this many entries, and the log before it dropped.
const SNAPSHOT_EVERY: u64 = if cfg!(test) { 8 } else { 1024 };
/// How long a follower has to take a snapshot: the state is at most `MAX_STATE_BYTES`, in one
/// message on the peers' connection.
const SNAPSHOT_MS: u64 = 30_000;
/// How long a proposal or a confirmation looks for a leader that answers.
pub const PATIENCE: Duration = Duration::from_secs(5);
/// A node rejoining asks its peers again after this.
const RETRY: Duration = Duration::from_millis(200);

/// The nodes a list names, as it is when asked (`Config::listed`); None: no one can say (the
/// node is stopping), which is no list that names none.
pub type Listed = Arc<dyn Fn() -> Option<Vec<u64>> + Send + Sync>;

pub struct Config {
    /// This node.
    pub id: u64,
    /// Its durable log and vote live under here.
    pub dir: PathBuf,
    /// The voters of a first start (`voter_set`), the log's first entry: every node's config
    /// must name the same (a probe's answer says them, and a first start waits until they
    /// agree). A cluster that has a log goes by the log's.
    pub voters: Vec<u64>,
    /// Every node of the cluster, this one included; empty: the voters. The others are
    /// learners, and every one is asked whether the cluster has a log (`settle`).
    pub nodes: Vec<u64>,
    /// The nodes of the operator's list this node goes by now, which may name more than the
    /// config (`nodes`): an empty directory asks these too, each time it asks (`told`).
    pub listed: Listed,
    pub heartbeat_ms: u64,
    /// An election timeout is drawn from this range. A follower stands for election after the
    /// leader's lease (the range's end) and then this: a dead leader is replaced in two to
    /// three times the range's end.
    pub election_ms: (u64, u64),
    /// Tests: every commit to `state.redb` waits for this lock first (a disk slow under load).
    pub hold_commit: Option<Arc<std::sync::Mutex<()>>>,
}

impl Default for Config {
    fn default() -> Config {
        Config {
            id: 0,
            dir: PathBuf::new(),
            voters: Vec::new(),
            nodes: Vec::new(),
            listed: Arc::new(|| Some(Vec::new())),
            heartbeat_ms: leader0_node::node::control_heartbeat_ms(),
            election_ms: leader0_node::node::control_election_ms(),
            hold_commit: None,
        }
    }
}

/// One request to a peer and its answer: the node gives this (its peer connections).
pub trait Wire: Send + Sync + 'static {
    /// `within`: how long the answer may take, None the peers' own timeout. (The library's
    /// messages are given the library's deadlines, a vote answered once committed; a command
    /// forwarded to the leader once it is committed, which a slow disk makes longer than the
    /// peer timeout: `Consensus::ask`.)
    fn send(
        &self,
        to: u64,
        msg: Bytes,
        within: Option<Duration>,
    ) -> BoxFuture<'static, anyhow::Result<Bytes>>;
}

openraft::declare_raft_types!(
    /// The library's types here: a `Command` an entry, its refusal the answer, a node an id,
    /// and what the membership says of a node, `Rejoins`.
    Types: D = Command, R = Result<(), String>, Node = Rejoins
);

/// What the library is told: this node's timeouts, a snapshot every `SNAPSHOT_EVERY` entries
/// with as many kept and purged at a time, and `SNAPSHOT_MS` to take one.
fn library_config(cfg: &Config) -> openraft::Config {
    openraft::Config {
        heartbeat_interval: cfg.heartbeat_ms,
        election_timeout_min: cfg.election_ms.0,
        election_timeout_max: cfg.election_ms.1,
        snapshot_policy: SnapshotPolicy::LogsSinceLast(SNAPSHOT_EVERY),
        max_in_snapshot_log_to_keep: SNAPSHOT_EVERY,
        purge_batch_size: SNAPSHOT_EVERY,
        // (the library gives a snapshot 200 ms: a state of megabytes is sent, decoded,
        // written and synced in that, or sent whole again and again)
        install_snapshot_timeout: SNAPSHOT_MS,
        ..Default::default()
    }
}

/// Opens (or atomically initializes) `dir/state.redb` and verifies its `FORMAT` version.
/// Refuses format-1 (`log`/`snapshot`) directories loudly rather than silently starting empty.
fn open_db(dir: &Path) -> anyhow::Result<Arc<redb::Database>> {
    let path = dir.join("state.redb");
    if !path.exists() {
        if dir.join("log").exists() || dir.join("snapshot").exists() {
            bail!(
                "{}: control-plane format 1 files found, expected format {FORMAT}",
                dir.display()
            );
        }
        std::fs::create_dir_all(dir)?;
        let tmp = dir.join("state.redb.tmp");
        let _ = std::fs::remove_file(&tmp);
        {
            let db = redb::Database::create(&tmp)?;
            let tx = db.begin_write()?;
            tx.open_table(META)?.insert("format", [2u8].as_slice())?;
            let _ = tx.open_table(ENTRIES)?;
            tx.commit()?;
        }
        std::fs::rename(&tmp, &path)?;
        File::open(dir)?.sync_all()?;
    }
    let db = redb::Database::open(&path).with_context(|| format!("{}", path.display()))?;
    let tx = db.begin_read()?;
    let meta = tx.open_table(META)?;
    let format = meta.get("format")?.map(|g| g.value().to_vec());
    drop(meta);
    drop(tx);
    anyhow::ensure!(
        format.as_deref().is_some_and(|f| matches!(f, [2..=FORMAT])),
        "{}: not a control-plane store of format {FORMAT} or one before it (format {:?})",
        path.display(),
        format,
    );
    Ok(Arc::new(db))
}

/// Whether the node found its directory empty and is not a voter yet (`meta["rejoin"]`).
fn rejoining(db: &redb::Database) -> anyhow::Result<bool> {
    Ok(db.begin_read()?.open_table(META)?.get("rejoin")?.is_some())
}

fn set_rejoining(db: &redb::Database, on: bool) -> anyhow::Result<()> {
    let tx = db.begin_write()?;
    {
        let mut meta = tx.open_table(META)?;
        match on {
            true => {
                meta.insert("rejoin", [1u8].as_slice())?;
                meta.insert("unconfirmed", [1u8].as_slice())?;
            }
            false => drop(meta.remove("rejoin")?),
        }
        let learners = meta.get("learners")?.is_some();
        meta.insert("format", [format_of(on, learners)].as_slice())?;
    }
    Ok(tx.commit()?)
}

/// Whether the node found its directory empty and has confirmed no copy since
/// (`meta["unconfirmed"]`; the Suspend model, `until_copy`): its log may be some of the
/// cluster's, and says nothing of what the rest suspends. A version before it leaves the mark
/// where it is.
fn wiped(db: &redb::Database) -> anyhow::Result<bool> {
    let meta = db.begin_read()?.open_table(META)?;
    Ok(meta.get("unconfirmed")?.is_some())
}

fn no_longer_wiped(db: &redb::Database) -> io::Result<()> {
    commit_now(db, None, |tx| {
        let mut meta = tx.open_table(META).map_err(io::Error::other)?;
        meta.remove("unconfirmed").map_err(io::Error::other)?;
        Ok(())
    })
}

/// The oldest format that reads a store: 4 once its log made a learner, 3 while the node
/// rejoins, else 2 (`FORMAT`).
fn format_of(rejoin: bool, learners: bool) -> u8 {
    match (rejoin, learners) {
        (_, true) => 4,
        (true, false) => 3,
        (false, false) => 2,
    }
}

/// Whether `entries` make a learner.
fn make_learners(entries: &[EntryOf<Types>]) -> bool {
    entries.iter().any(|e| match &e.payload {
        EntryPayload::Membership(m) => makes_format_4(m),
        _ => false,
    })
}

/// Whether a membership needs format 4: it makes a learner, or holds a node's mark
/// (`Rejoins`), which a node of the release before cannot read.
fn makes_format_4(m: &openraft::Membership<u64, Rejoins>) -> bool {
    m.non_write_voter_ids().next().is_some() || m.nodes().any(|(_, n)| n.is_some())
}

/// Marks the store format 4 in `tx` if what it commits makes a learner (`learners`; `FORMAT`):
/// in the commit that writes its entries or its snapshot, so that no node of format 3 reads a
/// log with a learner as one without.
fn mark_learners(tx: &redb::WriteTransaction, learners: bool) -> io::Result<()> {
    if !learners {
        return Ok(());
    }
    let mut meta = tx.open_table(META).map_err(io::Error::other)?;
    let marked = meta.get("learners").map_err(io::Error::other)?.is_some();
    if !marked {
        meta.insert("learners", [1u8].as_slice())
            .map_err(io::Error::other)?;
        meta.insert("format", [FORMAT].as_slice())
            .map_err(io::Error::other)?;
    }
    Ok(())
}

/// The commits of the library's log and vote under way, and since when the oldest: what
/// `Consensus::diagnosis` says the library waits for. One `Waiting` a commit, ended when it
/// is dropped (a commit's future dropped too).
#[derive(Default)]
struct Commits(Mutex<(u64, BTreeMap<u64, std::time::Instant>)>);

/// A commit under way: its number among them, ended when dropped.
struct Waiting(Arc<Commits>, u64);

impl Commits {
    fn start(self: &Arc<Self>) -> Waiting {
        let mut c = self.0.lock();
        let n = c.0;
        c.0 += 1;
        c.1.insert(n, crate::clock::now());
        Waiting(self.clone(), n)
    }

    /// The start of the oldest still under way (each start is no earlier than the one before).
    fn since(&self) -> Option<std::time::Instant> {
        self.0.lock().1.values().next().copied()
    }
}

impl Drop for Waiting {
    fn drop(&mut self) {
        self.0.0.lock().1.remove(&self.1);
    }
}

/// A node's log and vote: in memory for the library to read, and every change committed to
/// `state.redb` before the library is told it is done.
#[derive(Clone)]
struct Log(Arc<Mutex<LogInner>>);

struct LogInner {
    db: Arc<redb::Database>,
    hold: Option<Arc<std::sync::Mutex<()>>>,
    vote: Option<VoteOf<Types>>,
    purged: Option<LogIdOf<Types>>,
    entries: BTreeMap<u64, EntryOf<Types>>,
    /// Since when the library has waited for a commit of the log or the vote (`commit`), if it
    /// does: it waits for it before anything else, an election's timer too (`diagnosis`).
    committing: Arc<Commits>,
}

impl Log {
    fn open(db: Arc<redb::Database>) -> anyhow::Result<Log> {
        let tx = db.begin_read()?;
        let meta = tx.open_table(META)?;
        let vote = match meta.get("vote")? {
            Some(v) => Some(serde_json::from_slice(v.value()).context("vote in control store")?),
            None => None,
        };
        let purged = match meta.get("purged")? {
            Some(v) => Some(serde_json::from_slice(v.value()).context("purged in control store")?),
            None => None,
        };
        let mut entries = BTreeMap::new();
        for row in tx.open_table(ENTRIES)?.iter()? {
            let (k, v) = row?;
            let entry: EntryOf<Types> =
                serde_json::from_slice(v.value()).context("entry in control store")?;
            entries.insert(k.value(), entry);
        }
        Ok(Log(Arc::new(Mutex::new(LogInner {
            db,
            hold: None,
            vote,
            purged,
            entries,
            committing: Arc::default(),
        }))))
    }
}

impl RaftLogReader<Types> for Log {
    async fn try_get_log_entries<R>(&mut self, range: R) -> io::Result<Vec<EntryOf<Types>>>
    where
        R: std::ops::RangeBounds<u64> + Clone + std::fmt::Debug + OptionalSend,
    {
        Ok(self
            .0
            .lock()
            .entries
            .range(range)
            .map(|(_, e)| e.clone())
            .collect())
    }

    async fn read_vote(&mut self) -> io::Result<Option<VoteOf<Types>>> {
        Ok(self.0.lock().vote)
    }
}

impl RaftLogStorage<Types> for Log {
    type LogReader = Log;

    async fn get_log_state(&mut self) -> io::Result<LogState<Types>> {
        let log = self.0.lock();
        let last = log.entries.values().next_back().map(|e| e.log_id);
        Ok(LogState {
            last_purged_log_id: log.purged,
            last_log_id: last.or(log.purged),
        })
    }

    async fn get_log_reader(&mut self) -> Log {
        self.clone()
    }

    async fn save_vote(&mut self, vote: &VoteOf<Types>) -> io::Result<()> {
        let bytes = serde_json::to_vec(vote)?;
        self.commit(move |tx| {
            let mut meta = tx.open_table(META).map_err(io::Error::other)?;
            meta.insert("vote", bytes.as_slice())
                .map_err(io::Error::other)?;
            Ok(())
        })
        .await?;
        self.0.lock().vote = Some(*vote);
        Ok(())
    }

    async fn append<I>(&mut self, entries: I, flushed: IOFlushed<Types>) -> io::Result<()>
    where
        I: IntoIterator<Item = EntryOf<Types>> + OptionalSend,
    {
        let batch: Vec<EntryOf<Types>> = entries.into_iter().collect();
        let rows = (batch.iter())
            .map(|e| Ok((e.index(), serde_json::to_vec(e)?)))
            .collect::<io::Result<Vec<_>>>()?;
        let learners = make_learners(&batch);
        self.commit(move |tx| {
            mark_learners(tx, learners)?;
            let mut table = tx.open_table(ENTRIES).map_err(io::Error::other)?;
            for (index, bytes) in &rows {
                table
                    .insert(*index, bytes.as_slice())
                    .map_err(io::Error::other)?;
            }
            Ok(())
        })
        .await?;
        let mut log = self.0.lock();
        for entry in batch {
            log.entries.insert(entry.index(), entry);
        }
        flushed.io_completed(Ok(()));
        Ok(())
    }

    async fn truncate_after(&mut self, last: Option<LogIdOf<Types>>) -> io::Result<()> {
        let cut = last.map_or(0, |id| id.index + 1);
        self.commit(move |tx| {
            let mut table = tx.open_table(ENTRIES).map_err(io::Error::other)?;
            table.retain(|k, _| k < cut).map_err(io::Error::other)
        })
        .await?;
        self.0.lock().entries.split_off(&cut);
        Ok(())
    }

    async fn purge(&mut self, id: LogIdOf<Types>) -> io::Result<()> {
        let bytes = serde_json::to_vec(&id)?;
        self.commit(move |tx| {
            let mut meta = tx.open_table(META).map_err(io::Error::other)?;
            meta.insert("purged", bytes.as_slice())
                .map_err(io::Error::other)?;
            let mut table = tx.open_table(ENTRIES).map_err(io::Error::other)?;
            table.retain(|k, _| k > id.index).map_err(io::Error::other)
        })
        .await?;
        let mut log = self.0.lock();
        log.entries = log.entries.split_off(&(id.index + 1));
        log.purged = Some(id);
        Ok(())
    }
}

impl Log {
    /// Commits `write` to `state.redb` on a blocking thread, the log's lock not held: under a
    /// loaded disk a commit's fsync takes seconds, and on a worker of the runtime it held the
    /// requests the node answers there (`a_commit_stalled_on_its_disk_holds_no_worker`). The
    /// library makes one change of the log at a time, so they commit in its order.
    async fn commit(
        &self,
        write: impl FnOnce(&redb::WriteTransaction) -> io::Result<()> + Send + 'static,
    ) -> io::Result<()> {
        let (db, hold, committing) = {
            let log = self.0.lock();
            (log.db.clone(), log.hold.clone(), log.committing.clone())
        };
        let _waiting = committing.start();
        commit(db, hold, write).await
    }
}

/// Whether `n` of `of` nodes are more than half.
fn most(n: usize, of: usize) -> bool {
    2 * n > of
}

/// The prefixes that the state and the log on disk ever suspend, lifted since or not: which of
/// the log's entries are committed is the leader's to say.
fn suspended_on_disk<T: Tenancy>(log: &Log, machine: &Machine<T>) -> BTreeSet<String> {
    let state = machine.applied.lock().state.clone();
    let mut all: BTreeSet<String> = state.suspended_prefixes().cloned().collect();
    for e in log.0.lock().entries.values() {
        if let EntryPayload::Normal(Command::Suspend {
            prefixes,
            level: Some(_),
            ..
        }) = &e.payload
        {
            all.extend(prefixes.iter().cloned());
        }
    }
    all
}

/// Commits `write` to `db` on a blocking thread (`blocking`: the simulation's build, on this
/// one): a commit fsyncs, which under a loaded disk takes seconds. `hold`: what a test holds a commit with, as a slow disk would.
async fn commit(
    db: Arc<redb::Database>,
    hold: Option<Arc<std::sync::Mutex<()>>>,
    write: impl FnOnce(&redb::WriteTransaction) -> io::Result<()> + Send + 'static,
) -> io::Result<()> {
    leader0_node::node::blocking(move || commit_now(&db, hold.as_ref(), write))
        .await
        .map_err(io::Error::other)?
}

/// `commit` on the calling thread, which it blocks until the commit is on disk.
fn commit_now(
    db: &redb::Database,
    hold: Option<&Arc<std::sync::Mutex<()>>>,
    write: impl FnOnce(&redb::WriteTransaction) -> io::Result<()>,
) -> io::Result<()> {
    let _held = hold.map(|h| h.lock());
    let tx = db.begin_write().map_err(io::Error::other)?;
    write(&tx)?;
    tx.commit().map_err(io::Error::other)
}

/// What a node has applied: the state, up to where, and the last snapshot taken of it.
#[derive(Clone, Default)]
struct Applied<T> {
    state: Arc<StateOf<T>>,
    last: Option<LogIdOf<Types>>,
    membership: StoredMembershipOf<Types>,
    snapshot: Option<(SnapshotMetaOf<Types>, Vec<u8>)>,
}

/// The state machine: `State`, in memory, rebuilt at start from the snapshot in `state.redb`
/// and the log after it.
#[derive(Clone)]
struct Machine<T> {
    db: Arc<redb::Database>,
    applied: Arc<Mutex<Applied<T>>>,
    /// Tests: what `Config::hold_commit` holds, a snapshot's commit too.
    hold: Option<Arc<std::sync::Mutex<()>>>,
    /// Orders the snapshots kept, a built one and an installed one (`keep`).
    keeping: Arc<tokio::sync::Mutex<()>>,
    /// The node's copy of the state, which the node forgets as it stops (`apply`).
    plane: Option<Arc<PlaneOf<T>>>,
}

impl<T: Tenancy> Machine<T> {
    fn open(db: Arc<redb::Database>) -> anyhow::Result<Machine<T>> {
        let mut applied = Applied::default();
        let tx = db.begin_read()?;
        let meta_tbl = tx.open_table(META)?;
        match (
            meta_tbl.get("snapshot_meta")?,
            meta_tbl.get("snapshot_state")?,
        ) {
            (None, None) => {}
            (Some(m), Some(s)) => {
                let meta: SnapshotMetaOf<Types> = serde_json::from_slice(m.value())?;
                let state = s.value().to_vec();
                applied.state = Arc::new(
                    StateOf::load(&state)
                        .map_err(anyhow::Error::msg)
                        .context("the snapshot's state")?,
                );
                (applied.last, applied.membership) =
                    (meta.last_log_id, meta.last_membership.clone());
                applied.snapshot = Some((meta, state));
            }
            _ => bail!("incomplete snapshot in control-plane store"),
        }
        drop(meta_tbl);
        drop(tx);
        Ok(Machine {
            db,
            applied: Arc::new(Mutex::new(applied)),
            hold: None,
            keeping: Default::default(),
            plane: None,
        })
    }

    /// The plane stops at what this build cannot serve (`why`), and so does this node's part
    /// in the log: a stopped plane is a crashed node to its peers (crates/models/src/editions.rs,
    /// `halt` and `refuse`).
    fn stop(&self, why: String) -> io::Error {
        // (and the node serves no tenant from the copy it last confirmed: it waits as one
        // that has confirmed none, `class_unknown`, and keeps no class)
        self.plane.iter().for_each(|p| p.stop());
        io::Error::other(format!("{why}: the control plane stops"))
    }

    /// The snapshot is `state` as of `meta`: committed to `state.redb` first, then the one
    /// this node gives out. Committed on a blocking thread with no lock that a reader of the
    /// state takes (`a_snapshot_stalled_on_its_disk_holds_no_worker_and_no_reader`), one at a
    /// time, and never over a newer one kept meanwhile (a built snapshot and an installed one).
    async fn keep(&self, meta: SnapshotMetaOf<Types>, state: Vec<u8>) -> io::Result<()> {
        // (held by the commit itself until the snapshot is on disk and the one given out, so
        // the next checks what is kept only then, `a_snapshot_older_than_one_being_kept_is_
        // never_kept_over_it`; one let go by a snapshot dropped at shutdown runs on, and
        // `Consensus::shutdown` waits for it before the directory is free)
        let one = self.keeping.clone().lock_owned().await;
        let kept = self
            .applied
            .lock()
            .snapshot
            .as_ref()
            .map(|x| x.0.last_log_id);
        if kept.is_some_and(|kept| kept >= meta.last_log_id) {
            return Ok(());
        }
        let meta_bytes = serde_json::to_vec(&meta)?;
        let learners = makes_format_4(meta.last_membership.membership());
        let (db, hold, applied) = (self.db.clone(), self.hold.clone(), self.applied.clone());
        let keep = move || {
            commit_now(&db, hold.as_ref(), |tx| {
                mark_learners(tx, learners)?;
                let mut tbl = tx.open_table(META).map_err(io::Error::other)?;
                tbl.insert("snapshot_meta", meta_bytes.as_slice())
                    .map_err(io::Error::other)?;
                tbl.insert("snapshot_state", state.as_slice())
                    .map_err(io::Error::other)?;
                Ok(())
            })?;
            applied.lock().snapshot = Some((meta, state));
            drop(one);
            Ok(())
        };
        leader0_node::node::blocking(keep)
            .await
            .map_err(io::Error::other)?
    }
}

impl<T: Tenancy> RaftSnapshotBuilder<Types> for Machine<T> {
    type SnapshotData = Vec<u8>;

    async fn build_snapshot(&mut self) -> io::Result<SnapshotOf<Types, Vec<u8>>> {
        let (meta, snapshot) = {
            let applied = self.applied.lock();
            let (last_log_id, last_membership) = (applied.last, applied.membership.clone());
            let meta = SnapshotMeta {
                last_log_id,
                last_membership,
            };
            (meta, applied.state.encode())
        };
        self.keep(meta.clone(), snapshot.clone()).await?;
        Ok(Snapshot { meta, snapshot })
    }
}

impl<T: Tenancy> RaftStateMachine<Types> for Machine<T> {
    type SnapshotData = Vec<u8>;
    type SnapshotBuilder = Machine<T>;

    async fn applied_state(
        &mut self,
    ) -> io::Result<(Option<LogIdOf<Types>>, StoredMembershipOf<Types>)> {
        let applied = self.applied.lock();
        Ok((applied.last, applied.membership.clone()))
    }

    /// Every committed entry, in order. A command the state refuses is answered with the
    /// reason and changes nothing, on every node alike.
    async fn apply<S>(&mut self, mut entries: S) -> io::Result<()>
    where
        S: Stream<Item = io::Result<EntryResponder<Types>>> + Unpin + OptionalSend,
    {
        while let Some(next) = entries.next().await {
            let (entry, responder) = next?;
            // (a command this edition does not serve, a tenant's on a Core node, is not counted
            // applied and no answer is sent: the plane stops below. Its state stays the log's
            // prefix, as `NoTenants::apply` changes nothing; crates/models/src/editions.rs, `halt`)
            let halt = match &entry.payload {
                EntryPayload::Normal(c) if !StateOf::<T>::serves(c) => {
                    Some(format!("{c}: {}", crate::control::NEEDS_ENTERPRISE))
                }
                _ => None,
            };
            let mut applied = self.applied.lock();
            if halt.is_none() {
                applied.last = Some(entry.log_id);
            }
            let answer = match entry.payload {
                EntryPayload::Blank => Ok(()),
                // (`make_mut` copies the state only while a `Plane` still holds the last one)
                EntryPayload::Normal(c) => Arc::make_mut(&mut applied.state)
                    .apply(&c)
                    .map_err(String::from),
                EntryPayload::Membership(m) => {
                    applied.membership = StoredMembership::new(applied.last, m);
                    Ok(())
                }
            };
            // (a build without a class setting, the design notes §4.3: it applies every entry as every build
            // does, so no plane differs by build, and stops at a class it cannot serve; a
            // stopped plane is a crashed node to its peers)
            if let Some(why) = halt.or_else(|| applied.state.unserved()) {
                return Err(self.stop(why));
            }
            responder.into_iter().for_each(|r| r.send(answer.clone()));
        }
        Ok(())
    }

    async fn get_snapshot_builder(&mut self) -> Machine<T> {
        self.clone()
    }

    async fn install_snapshot(
        &mut self,
        meta: &SnapshotMetaOf<Types>,
        snapshot: Vec<u8>,
    ) -> io::Result<()> {
        let state = StateOf::<T>::read(&snapshot)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        // (one it cannot serve is not read without what it holds: crates/models/src/
        // editions.rs, `refuse`)
        if let Some(why) = state.unserved() {
            return Err(self.stop(why));
        }
        self.keep(meta.clone(), snapshot).await?;
        let mut applied = self.applied.lock();
        (applied.state, applied.last) = (Arc::new(state), meta.last_log_id);
        applied.membership = meta.last_membership.clone();
        Ok(())
    }

    async fn get_current_snapshot(&mut self) -> io::Result<Option<SnapshotOf<Types, Vec<u8>>>> {
        let kept = self.applied.lock().snapshot.clone();
        Ok(kept.map(|(meta, snapshot)| Snapshot { meta, snapshot }))
    }
}

/// What one node asks another. The answer is the type its sender expects, encoded the same way.
#[derive(Serialize, Deserialize)]
enum Msg {
    Append(AppendEntriesRequest<Types>),
    Vote(VoteRequest<Types>),
    /// A leader hands its leadership to you: `TransferLeaderResponse`.
    Transfer(TransferLeaderRequest<Types>),
    /// The state's bytes follow the message (`split`), at most `control::MAX_STATE_BYTES`.
    // Limitation: a snapshot is one message, so a state is bounded by a frame. Send it in
    // parts when a cluster outgrows `MAX_STATE_BYTES`.
    Snapshot(VoteOf<Types>, SnapshotMetaOf<Types>),
    /// Commit this, if you are the leader: `Option<Result<(), String>>`, None if not.
    Propose(Command),
    /// How far is the log committed, if you are still the leader: `Option<u64>`, None if not.
    ReadIndex,
    /// Your vote, your log's last index, whether you are gated, and your voters (`Probed`).
    /// An entry past the first (index 0, the voters'), or a committed vote: you heard from a
    /// leader.
    Probe,
    /// Make this node, which found its directory empty, a learner, and a voter once it holds
    /// your log, if you are the leader: `Option<bool>`, Some(true) once it is a voter.
    Rejoin(u64),
    /// This node, whose log goes this far, takes your entries if you lead: `Option<VoteOf>`,
    /// your vote once your replication to it starts from what it holds. (One that went
    /// further when its directory went would see its log go back, where the library stops: it
    /// hands its leadership to another voter instead, whose replication starts afresh.)
    Clear(u64, Option<u64>),
    /// An operator's change of the voters, if you are the leader (`Consensus::change`):
    /// `Option<Result<Members, String>>`, the voters after it, None if not.
    Change(VoterChange),
}

pub use crate::proto::VoterChange;

/// The control plane's voters and learners, as a node's copy of the log has them.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Members {
    pub voters: Vec<u64>,
    pub learners: Vec<u64>,
    /// The learners that are voters demoted while they rejoin (`Rejoins`): the voters they
    /// will be once they hold the log. One whose machine is gone for good is given up with a
    /// demotion (`VoterChange::Demote`).
    pub rejoining: Vec<u64>,
    pub leader: Option<u64>,
}

/// The voters of a cluster's first start (`Config::voters`): `count` of `nodes` (id, failure
/// domain), by default three, or every node of a cluster of fewer; never an even number above
/// two (the one past an odd count adds no failure it survives). One node of each domain in
/// turn, the domains by name and their nodes by id, so that a domain lost takes as few voters as
/// it can; the same set whatever order the nodes are named in.
pub fn voter_set(nodes: &[(u64, &str)], count: Option<usize>) -> Vec<u64> {
    // (a node named twice is one node, of the first domain it is named in)
    let mut seen = BTreeSet::new();
    let nodes: Vec<(u64, &str)> = (nodes.iter().copied())
        .filter(|&(id, _)| seen.insert(id))
        .collect();
    let mut want = count.unwrap_or(3).min(nodes.len());
    if want > 2 && want.is_multiple_of(2) {
        want -= 1;
    }
    let mut domains: BTreeMap<&str, Vec<u64>> = BTreeMap::new();
    for &(id, domain) in &nodes {
        domains.entry(domain).or_default().push(id);
    }
    let mut domains: Vec<std::collections::VecDeque<u64>> = (domains.into_values())
        .map(|mut ids| {
            ids.sort_unstable();
            ids.dedup();
            ids.into()
        })
        .collect();
    let mut out = Vec::new();
    while out.len() < want {
        for d in &mut domains {
            if out.len() < want
                && let Some(id) = d.pop_front()
            {
                out.push(id);
            }
        }
    }
    out.sort_unstable();
    out
}

/// The change that replaces a voter that is gone, if there is one to make (the VoterSwap model,
/// crates/models/src/voter_swap.rs, Decide). Of `voters` and those that `rejoin` (voters again
/// once they hold the log), the one to go is one that is `silent`, one that rejoins first
/// (`rejoin_first`), else one that an operator's list (`by_list`) leaves out (rule `listed`).
/// - A learner takes its place: one of `spare`, that answer and hold the log (`up_only`), in the
///   list, of the failure domain with the fewest of the voters that stay (`list`: id, domain).
/// - Of an even set none does (`finish`): a leader lost between a promotion and the demotion
///   left it, or an operator, and the voter gone is demoted.
///
/// None while fewer than three that hold the log would be left (`change_local` refuses it): one
/// that rejoins is a voter soon, or silent, and goes first. None of fewer than three voters
/// either: one lost of two leaves no majority to replace it.
fn voter_to_replace(
    voters: &BTreeSet<u64>,
    rejoin: &BTreeSet<u64>,
    silent: &BTreeSet<u64>,
    spare: &BTreeSet<u64>,
    list: &BTreeMap<u64, String>,
    by_list: bool,
) -> Option<VoterChange> {
    let all = voters | rejoin;
    let left_out = |v: &&u64| by_list && !list.contains_key(v);
    let mut dead = rejoin
        .intersection(silent)
        .chain(voters.intersection(silent));
    let &dead = dead.next().or_else(|| all.iter().find(left_out))?;
    let even = all.len().is_multiple_of(2);
    // (the voters that hold the log, and the one promoted, with the one to go)
    let hold = voters.len() + !even as usize;
    if all.len() < 3 || (voters.contains(&dead) && hold <= 3) {
        return None;
    }
    if even {
        return Some(VoterChange::Demote(dead));
    }
    let share = |id: u64| {
        let stay = all.iter().filter(|&&v| v != dead);
        stay.filter(|v| list.get(v) == list.get(&id)).count()
    };
    let able = spare.iter().filter(|id| list.contains_key(id));
    let &with = able.min_by_key(|&&id| share(id))?;
    Some(VoterChange::Replace { dead, with })
}

fn encode(msg: &impl Serialize) -> Bytes {
    let mut out = vec![WIRE];
    serde_json::to_writer(&mut out, msg).expect("a message is JSON");
    out.into()
}

/// A message and the bytes after it (a snapshot's state).
fn split<M: DeserializeOwned>(bytes: &[u8]) -> anyhow::Result<(M, &[u8])> {
    let Some((&WIRE, body)) = bytes.split_first() else {
        bail!("not a control-plane message of version {WIRE}");
    };
    let mut values = serde_json::Deserializer::from_slice(body).into_iter();
    let msg = values.next().context("an empty message")??;
    Ok((msg, &body[values.byte_offset()..]))
}

fn decode<M: DeserializeOwned>(bytes: &[u8]) -> anyhow::Result<M> {
    let (msg, rest) = split(bytes)?;
    anyhow::ensure!(rest.is_empty(), "bytes after a control-plane message");
    Ok(msg)
}

/// What the membership holds of a node beside its id: `Some(true)` for a learner that is a
/// voter demoted while it rejoins (`Consensus::rejoin_at`), promoted again once it holds the
/// log; else `None`. (A node of the release before held `()`, written `null`: `None`.)
pub type Rejoins = Option<bool>;

/// The library's calls to one peer.
struct Peer {
    to: u64,
    wire: Arc<dyn Wire>,
}

impl Peer {
    /// Sent within the library's deadline, not the peers' own timeout: a vote is answered once
    /// its voter has committed it, which a loaded disk makes slower than the peers' timeout.
    /// The wire's (the library's soft one) ends a call that heard nothing before the library's
    /// hard one does, so that the wire drops a stalled link (`peer_raw_within`).
    async fn call<A: DeserializeOwned>(
        &self,
        msg: Bytes,
        option: RPCOption,
    ) -> Result<A, Unreachable<Types>> {
        let within = Some(option.soft_ttl());
        let sent = tokio::time::timeout(option.hard_ttl(), self.wire.send(self.to, msg, within));
        let answer = sent.await.map_err(anyhow::Error::from).flatten();
        answer
            .and_then(|a| decode(&a))
            .map_err(Unreachable::from_string)
    }
}

struct Network(Arc<dyn Wire>);

impl RaftNetworkFactory<Types> for Network {
    type Network = Peer;

    async fn new_client(&mut self, to: u64, _: &Rejoins) -> Peer {
        Peer {
            to,
            wire: self.0.clone(),
        }
    }
}

impl RaftNetworkV2<Types> for Peer {
    type SnapshotData = Vec<u8>;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<Types>,
        option: RPCOption,
    ) -> Result<AppendResult<Types>, RPCError<Types>> {
        let answer: StreamAppendResult<Types> =
            self.call(encode(&Msg::Append(rpc)), option).await?;
        Ok(answer.map_err(Into::into))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<Types>,
        option: RPCOption,
    ) -> Result<VoteResponse<Types>, RPCError<Types>> {
        Ok(self.call(encode(&Msg::Vote(rpc)), option).await?)
    }

    async fn transfer_leader(
        &mut self,
        req: TransferLeaderRequest<Types>,
        option: RPCOption,
    ) -> Result<TransferLeaderResponse<Types>, RPCError<Types>> {
        Ok(self.call(encode(&Msg::Transfer(req)), option).await?)
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<Types>,
        snapshot: SnapshotOf<Types, Vec<u8>>,
        _cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        option: RPCOption,
    ) -> Result<SnapshotResponse<Types>, StreamingError<Types>> {
        let msg = encode(&Msg::Snapshot(vote, snapshot.meta));
        let msg = [&msg[..], &snapshot.snapshot].concat();
        Ok(self.call(msg.into(), option).await?)
    }
}

/// A node's part in the control plane's log, of the edition `T` (`control::Tenancy`).
pub struct ConsensusOf<T: Tenancy> {
    id: u64,
    /// The voters of a first start (`Config::voters`).
    first: BTreeSet<u64>,
    /// Every node of the cluster, this one included (`Config::nodes`).
    nodes: BTreeSet<u64>,
    /// The operator's list's (`Config::listed`).
    listed: Listed,
    /// The end of the election range (`Config::election_ms`): `heard`.
    lease: Duration,
    /// Held by the leader's changes of the membership that read it first (a rejoin, an
    /// operator's change, `reconcile`): each reads it and makes its steps alone, so that one
    /// does not undo or outrun another's (two demotions that each counted four voters).
    changing: tokio::sync::Mutex<()>,
    /// The term this node leads and when `replace_voter` first saw it lead.
    led_since: Mutex<Option<(u64, tokio::time::Instant)>>,
    raft: Raft<Types, Machine<T>>,
    gate: Mutex<Gate>,
    /// Its rejoin answered and not yet said as what (`settle`).
    unsaid: std::sync::atomic::AtomicBool,
    /// The prefixes its disk had suspended as it opened (`suspended_on_disk`), and whether a
    /// peer has said that the cluster has a log, once one answered this node's `settle`.
    suspended: BTreeSet<String>,
    wiped: std::sync::atomic::AtomicBool,
    cluster_has_log: Mutex<Option<bool>>,
    /// `settle`, while it runs.
    settling: Mutex<Option<tokio::task::JoinHandle<()>>>,
    applied: Arc<Mutex<Applied<T>>>,
    wire: Arc<dyn Wire>,
    plane: Arc<PlaneOf<T>>,
    /// The directory's lock (`hold`), let go at `shutdown`.
    held: Mutex<Option<std::fs::File>>,
    /// `state.redb`, open until its last holder is gone (a snapshot's task, or its commit on
    /// a blocking thread, may outlive the library's shutdown): waited for at `shutdown`.
    db: std::sync::Weak<redb::Database>,
    /// How its rejoin has gone (`diagnosis`): the `Msg::Clear` rounds it asked, those no
    /// leader cleared it in, and the `Msg::Rejoin`s that did not promote it.
    clears: AtomicU64,
    unclear: AtomicU64,
    rejoins_failed: AtomicU64,
    /// The rejoining nodes this node, leading, handed its leadership on for, not clearing them.
    handoffs: AtomicU64,
    /// Since when the library has waited for a commit of its log or vote (`LogInner`), for
    /// `diagnosis`: not the log itself, which holds `state.redb` open past `shutdown`.
    committing: Arc<Commits>,
}

/// What a node that found its directory empty takes from its peers until it is a voter
/// again (WipedVoter: it neither votes nor stands, `enable_elect` off, until Ungate). It has
/// forgotten its vote too: entries are taken only from a leader no older than the newest vote
/// of enough voters (`told`), which is at least every leader it helped elect, so no leader
/// deposed without knowing it counts its answers.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Gate {
    /// No vote, no entries: its peers have not said whether the cluster has a log.
    Shut,
    /// No vote; entries from the leader it was cleared by (`Msg::Clear`), if that leader is
    /// of at least the floor.
    Floor {
        floor: VoteOf<Types>,
        leader: Option<VoteOf<Types>>,
    },
    /// A first start: votes and entries of at least this vote, until its own vote is.
    Fresh(VoteOf<Types>),
    Open,
}

/// A peer's answer to `Msg::Probe`: its vote, its log's last index, whether it is gated
/// before its own probe has settled or its rejoin (`Gate::Shut`, `Gate::Floor`), and its
/// voters: its log's, or its config's first start's if it has no log.
type Probed = (VoteOf<Types>, Option<u64>, bool, Vec<u64>);

/// What a node gated at `open` makes of its peers' answers (each with the node that gave
/// it; `others` of them asked, `first` the voters of its config's first start): its gate, or
/// None to ask again. A first start if every other node answered, none heard from a leader
/// (no entry past its log's first, no committed vote: a log is the durable word, a vote is
/// committed only until its node stands for election, `MC_wiped_known_by_vote`) and every one
/// names `first` its voters (the log's first entry is the same on every node); a rejoin at the
/// newest vote among them if one did and enough voters answered, of the nodes not gated
/// themselves: a majority of each set of voters an answer names, or every other node. A leader
/// the node helped elect was voted for by a majority of the voters it had, and a majority of
/// those or of a set one voter from them meets it (Voters' `tell`,
/// crates/models/src/voters.rs). Not of the sets as one: a voter replaced since names
/// the voters it knew. Not half: a leader deposed with a voter added names four, and is half of
/// them with the one added. Not every other node of the set: one that lags names the one or two
/// voters there were before the cluster grew. (A learner, which never voted, is in no set.)
/// `beyond`: the nodes an operator's list names that neither the config nor an answer does, asked
/// too: the operator gave a cluster that list, so no first start is taken while one is silent
/// (what their own configs name first is not this node's to compare).
/// Limitation: a rejoin waits for a majority besides the node itself. Four voters with one gone for
/// good and another wiped wait for the one gone: two are left of four, a majority of neither the
/// voters nor what may have elected a leader, and no change of the voters commits. A node gone for
/// good that is no voter ends the wait once it is out of the operator's list
/// (`leader0-node place`; with no leader, on nodes with `control` off:
/// docs/runbooks/replace-a-node.md) and of the wiped node's own config; a voter that comes back must be in the
/// list again too, or no node dials it. `settle` logs whom it waits for. And a
/// voter replaced long since, up again with its old log, holds it back while too few of the
/// voters it names are up: stop that one, or wipe it.
fn told(
    answers: &[(u64, Probed)],
    others: usize,
    beyond: &BTreeSet<u64>,
    first: &BTreeSet<u64>,
) -> Option<Gate> {
    let heard = answers.iter().any(|(_, a)| heard(a));
    // (a gated node's vote is one it does not remember: no floor, and it counts for nothing)
    let ungated = || answers.iter().filter(|(_, a)| !a.2);
    let every = ungated().count() == others + beyond.len();
    let enough = every
        || ungated().all(|(_, (.., voters))| {
            ungated().filter(|(id, _)| voters.contains(id)).count() * 2 > voters.len()
        });
    let floor = (ungated().map(|(_, a)| a.0)).reduce(|m, v| if v > m { v } else { m });
    let named = || answers.iter().filter(|(id, _)| !beyond.contains(id));
    let agree = named().all(|(_, a)| a.3.iter().eq(first.iter()));
    match floor {
        Some(floor) if heard && enough => Some(Gate::Floor {
            floor,
            leader: None,
        }),
        _ if !heard && answers.len() == others + beyond.len() && agree => {
            Some(floor.map_or(Gate::Open, Gate::Fresh))
        }
        _ => None,
    }
}

/// The nodes of `asked` that `told` waits for: those that gave no answer, and in a rejoin (`rejoin`:
/// a peer has said there is a log) those gated themselves, whose answers count for nothing. (Every
/// node of a first start is gated, and its answer is all that is asked of it.)
fn silent<'a>(
    asked: impl Iterator<Item = &'a u64>,
    answers: &[(u64, Probed)],
    rejoin: bool,
) -> BTreeSet<u64> {
    let counts = |v: &u64| (answers.iter()).any(|(id, a)| id == v && !(rejoin && a.2));
    asked.copied().filter(|v| !counts(v)).collect()
}

/// Whether a peer's answer says the cluster has a log: of a node that heard from a leader and is
/// not gated itself.
fn knows(a: &Probed) -> bool {
    !a.2 && heard(a)
}

/// Whether a peer's answer, gated or not, is of a node that heard from a leader (`told`).
fn heard(a: &Probed) -> bool {
    a.0.is_committed() || a.1.is_some_and(|i| i > 0)
}

/// Whether a peer of the config names other voters than `first` for the first start: one that heard
/// from no leader, which names its config's, or its log's first entry's, the same.
fn differs(answers: &[(u64, Probed)], beyond: &BTreeSet<u64>, first: &BTreeSet<u64>) -> bool {
    let pristine = |a: &Probed| !a.0.is_committed() && a.1.is_none_or(|i| i == 0);
    (answers.iter().filter(|(id, _)| !beyond.contains(id)))
        .any(|(_, a)| pristine(a) && !a.3.iter().eq(first.iter()))
}

/// Whether `settle` says now whom it waits for, if it `waits`: once it has for `patience`, from
/// `at` on, and each minute after.
fn due(waits: bool, patience: Duration, at: &mut tokio::time::Instant) -> bool {
    let now = crate::clock::tokio_now();
    if !waits {
        *at = now + patience;
    }
    let due = now >= *at;
    if due {
        *at = now + Duration::from_secs(60);
    }
    due
}

/// Whether a node behind `gate` takes a vote asked for (`ask`) or a leader's entries, of
/// `vote`: rejoining, no vote, and entries only from the leader that cleared it; at a first
/// start, both at the floor and above.
fn admitted(gate: Gate, vote: &VoteOf<Types>, ask: bool) -> bool {
    match gate {
        Gate::Open => true,
        Gate::Floor {
            leader: Some(l), ..
        } => !ask && vote.leader_id() == l.leader_id(),
        Gate::Floor { leader: None, .. } | Gate::Shut => false,
        Gate::Fresh(floor) => vote.leader_id() >= floor.leader_id(),
    }
}

/// The leader a rejoining node takes entries from: the newest of the votes the nodes that
/// lead answered `Msg::Clear` with, if it is at the floor or above.
fn clearer(
    votes: impl IntoIterator<Item = VoteOf<Types>>,
    floor: VoteOf<Types>,
) -> Option<VoteOf<Types>> {
    (votes.into_iter())
        .filter(|v| v.leader_id() >= floor.leader_id())
        .reduce(|m, v| if v > m { v } else { m })
}

/// The voter a leader (`me`) hands its leadership to rather than clear node `id`: another,
/// and not `id`, which stands for no election while it rejoins. It may name a node that
/// cannot lead (down, or rejoining too, which refuses it): the election timer is then the
/// fallback.
fn handoff(voters: &BTreeSet<u64>, me: u64, id: u64) -> Option<u64> {
    // (a learner leads nothing: only a voter of the log is named)
    voters.iter().copied().find(|&v| v != me && v != id)
}

/// One instance a directory: two raft instances on one log write it over each other (a node
/// dropped and opened again in one process while its old control plane is still stopping, or
/// two processes given one data directory). An open waits up to `PATIENCE` twice for the
/// holder to shut down (a restart: the old one stops within a quarter of a lease), then
/// refuses.
async fn hold(dir: &Path) -> anyhow::Result<std::fs::File> {
    std::fs::create_dir_all(dir)?;
    let path = dir.join("lock");
    let f = std::fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&path)?;
    let until = crate::clock::tokio_now() + 2 * PATIENCE;
    loop {
        match f.try_lock() {
            Ok(()) => return Ok(f),
            Err(std::fs::TryLockError::WouldBlock) if crate::clock::tokio_now() < until => {
                tokio::time::sleep(Duration::from_millis(20)).await
            }
            // (or the lock itself failed: refused all the same)
            Err(e) => bail!("{}: another control plane holds it ({e})", path.display()),
        }
    }
}

/// What `write_local` says of an entry the library discarded, on whichever node: `propose`
/// asks again on it.
// Limitation: matched by its text, which crosses the wire as an error's; a typed answer is a
// change of the peers' message format (`WIRE`)
const DISCARDED: &str = "the entry was discarded on a change of leader";

/// What the leader answered; None if this node is not the leader, and did nothing.
fn led<A, E>(answer: Result<A, RaftError<Types, E>>) -> anyhow::Result<Option<A>>
where
    E: TryAsRef<openraft::errors::ForwardToLeader<Types>>
        + std::error::Error
        + Send
        + Sync
        + 'static,
{
    match answer {
        Ok(answer) => Ok(Some(answer)),
        Err(e) if e.forward_to_leader().is_some() => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// What the leader answered a change of the membership; None, as `led`'s, if this node does
/// not lead, and also if the library has another change under way (`InProgress`), or this node
/// no longer leads the term the change was asked under (`PreconditionFailed`): asked again.
fn changed<A>(
    answer: Result<A, RaftError<Types, ClientWriteError<Types>>>,
) -> anyhow::Result<Option<A>> {
    use openraft::errors::ChangeMembershipError;
    match answer {
        Err(RaftError::APIError(
            ClientWriteError::ChangeMembershipError(ChangeMembershipError::InProgress(_))
            | ClientWriteError::PreconditionFailed(_),
        )) => Ok(None),
        answer => led(answer),
    }
}

/// What node `me` is once it has rejoined, by the membership its own log gives: a voter, or a
/// learner no rejoin marked (`Rejoins`). None: its rejoin is still on its way there.
fn role(m: &openraft::alias::MembershipOf<Types>, me: u64) -> Option<&'static str> {
    if m.voter_ids().any(|v| v == me) {
        return Some("a voter");
    }
    (m.get_node(&me) == Some(&None)).then_some("a learner")
}

/// How long a runtime takes to end, after it drops the core's task (`core_panicked`).
const ENDED: Duration = Duration::from_secs(1);

/// Whether the library's core panicked, by its metrics: `RaftCore::main` says why it stopped
/// (`running_state`) before it ends, and a panic ends it with nothing said, or with
/// `Fatal::Panicked`. `Consensus::open` aborts the process then (`leader0_node::panics`); a stop
/// or a storage error is answered as before. Pending while the core runs. A runtime that ends
/// drops the core's task, which ends with nothing said too; its watcher, dropped with it within
/// `ENDED`, says nothing then.
async fn core_panicked(
    mut m: openraft::alias::WatchReceiverOf<Types, openraft::RaftMetrics<Types>>,
) -> bool {
    use openraft::async_runtime::watch::WatchReceiver;
    use openraft::errors::Fatal;
    loop {
        match &m.borrow_watched().running_state {
            Err(Fatal::Panicked) => return true,
            Err(_) => return false,
            Ok(()) => {}
        }
        if m.changed().await.is_err() && m.borrow_watched().running_state.is_ok() {
            // Limitation: a runtime ending in more than `ENDED` reads as a panic; a flag from the
            // panic hook if one is seen
            tokio::time::sleep(ENDED).await;
            return true;
        }
    }
}

/// The Enterprise edition's.
pub type Consensus = ConsensusOf<Edition>;

impl<T: Tenancy> ConsensusOf<T> {
    /// Opens (and recovers from `dir`) and starts. The cluster forms by itself once every one
    /// of `voters` has been up (`settle`): a node with no log names the voters as the log's
    /// first entry, the same entry on every node, and the first election settles whose log it
    /// is. A node with a log needs a majority up, as ever.
    pub async fn open(
        cfg: Config,
        wire: Arc<dyn Wire>,
        plane: Arc<PlaneOf<T>>,
    ) -> anyhow::Result<Arc<ConsensusOf<T>>> {
        let mut config = library_config(&cfg);
        let held = Mutex::new(Some(hold(&cfg.dir).await?));
        let db = open_db(&cfg.dir)?;
        let (log, mut machine) = (Log::open(db.clone())?, Machine::open(db.clone())?);
        let committing = log.0.lock().committing.clone();
        // An empty directory: a first start of the cluster, or this node's directory lost
        // (WipedVoter's Wipe). Noted before anything is taken into it, so that a node stopped
        // while it rejoins starts gated again.
        let (empty, stored) = {
            let l = log.0.lock();
            let last = (l.entries.keys().next_back().copied()).or(l.purged.map(|p| p.index));
            let empty = l.vote.is_none() && l.entries.is_empty() && l.purged.is_none();
            (empty && machine.applied.lock().snapshot.is_none(), last)
        };
        if empty {
            set_rejoining(&db, true)?;
        }
        let gated = rejoining(&db)?;
        let suspended = suspended_on_disk(&log, &machine);
        let wiped = wiped(&db)?;
        config.enable_elect = !gated;
        let store = db;
        log.0.lock().hold = cfg.hold_commit.clone();
        machine.hold = cfg.hold_commit.clone();
        machine.plane = Some(plane.clone());
        let (applied, db) = (machine.applied.clone(), Arc::downgrade(&machine.db));
        let config = Arc::new(config.validate()?);
        let raft = Raft::new(cfg.id, config, Network(wire.clone()), log, machine).await?;
        // (a core that panicked leaves the node half alive: the process ends instead)
        let panicked = core_panicked(raft.metrics());
        tokio::spawn(leader0_node::panics::abort_if(
            panicked,
            "the control plane's core panicked",
        ));
        // The library's metrics read as an empty node's until its core has read the store,
        // and a probe is answered from them: a node opened again while a wiped one probed
        // told it the cluster had no log, and it took a first start (WipedVoter's `loaded`,
        // `MC_wiped_probe_unloaded`). Nothing is answered before they say what was read (its
        // last index; the vote is in the same report).
        let read = move |m: &openraft::RaftMetrics<Types>| m.last_log_index >= stored;
        raft.wait(Some(PATIENCE))
            .metrics(read, "the store read")
            .await?;
        let c = Arc::new(ConsensusOf {
            id: cfg.id,
            nodes: (cfg.nodes.iter().chain(&cfg.voters).copied()).collect(),
            listed: cfg.listed,
            first: cfg.voters.into_iter().collect(),
            lease: Duration::from_millis(cfg.election_ms.1),
            changing: tokio::sync::Mutex::new(()),
            led_since: Mutex::new(None),
            raft,
            gate: Mutex::new(if gated { Gate::Shut } else { Gate::Open }),
            unsaid: Default::default(),
            suspended,
            wiped: wiped.into(),
            cluster_has_log: Default::default(),
            settling: Mutex::new(None),
            clears: AtomicU64::new(0),
            unclear: AtomicU64::new(0),
            rejoins_failed: AtomicU64::new(0),
            handoffs: AtomicU64::new(0),
            committing,
            applied,
            wire,
            plane,
            held,
            db,
        });
        // (a cluster of one has no one to ask: no node in its config, nor in an operator's list,
        // whose nodes reach this one only once it listens, after this returns)
        let listed = (c.listed)();
        let alone = (listed.as_ref()).is_some_and(|l| l.iter().chain(&c.nodes).all(|&v| v == c.id));
        if gated && alone {
            c.clone().settle(store).await;
        } else if gated {
            *c.settling.lock() = Some(tokio::spawn(c.clone().settle(store)));
        } else {
            drop(store);
        }
        Ok(c)
    }

    /// A node gated at `open`: a first start of the cluster if every other node says it never
    /// heard from a leader (it initializes the log, as they do), else its directory was lost
    /// and it rejoins (WipedVoter, `Tell::Every`; `MC_wiped_first_by_majority` is what a
    /// majority's word alone lets through). Once a leader answers that it promoted it, it
    /// votes and stands (Ungate).
    /// Limitation: a first start waits for every node to answer, and a rejoin for a
    /// majority of the voters or every other node (`told`); one node that never comes holds a first start back.
    async fn settle(self: Arc<Self>, db: Arc<redb::Database>) {
        // (the config's nodes, and the voters the answers name: a voter a newer list added is
        // in no config of the nodes before it)
        let mut others: Vec<u64> = self
            .nodes
            .iter()
            .copied()
            .filter(|&v| v != self.id)
            .collect();
        // (None: a first start; else the floor it rejoins at)
        let mut said = false;
        // (nodes started one after another are not worth a line each)
        let mut say = crate::clock::tokio_now() + PATIENCE;
        // (a peer said there is a log, whether or not it answers now)
        let mut logged = false;
        let rejoin = loop {
            let me = &self;
            // (the operator's list's nodes that no config or answer names)
            let Some(listed) = (self.listed)() else {
                tokio::time::sleep(RETRY).await;
                continue;
            };
            let beyond: BTreeSet<u64> = (listed.into_iter())
                .filter(|v| *v != self.id && !others.contains(v))
                .collect();
            let probes = (others.iter().chain(&beyond))
                .map(|&to| async move { Some((to, me.call::<Probed>(to, &Msg::Probe).await?)) });
            let answers: Vec<(u64, Probed)> = (futures::future::join_all(probes).await)
                .into_iter()
                .flatten()
                .collect();
            // (of a node that heard from a leader alone: a pristine one names its config's,
            // which may be a typo, `told`'s `agree`)
            let named = (answers.iter())
                .filter(|(_, a)| knows(a))
                .flat_map(|(_, a)| a.3.iter().copied());
            let new: BTreeSet<u64> = named
                .filter(|&v| v != self.id && !others.contains(&v))
                .collect();
            if !new.is_empty() {
                others.extend(new);
                continue;
            }
            let first = &self.first;
            if differs(&answers, &beyond, first) && !std::mem::replace(&mut said, true) {
                tracing::error!(
                    "the control plane's first start: a peer's config names other voters than \
                     this node's {first:?} (`control_voters` and the list must be the same on every node)"
                );
            }
            logged |= answers.iter().any(|(_, a)| heard(a));
            if logged {
                *self.cluster_has_log.lock() = Some(true);
            } else if most(answers.len() + 1, others.len() + beyond.len() + 1) {
                *self.cluster_has_log.lock() = Some(false);
            }
            if let Some(gate) = told(&answers, others.len(), &beyond, &self.first) {
                *self.gate.lock() = gate;
                match gate {
                    Gate::Floor { floor, .. } => break Some(floor),
                    _ => break None,
                }
            }
            let now = silent(others.iter().chain(&beyond), &answers, logged);
            if due(!now.is_empty(), PATIENCE, &mut say) {
                tracing::warn!(
                    "the control plane's directory is empty: whether the cluster has a log, and \
                     what this node may have promised in it, waits for nodes {now:?} (down, not \
                     reached, or waiting too). A first start needs every node; a rejoin a majority \
                     of the voters besides this node, or every other node. One gone for good that is \
                     no voter is left out of the operator's list and of this node's config; a voter \
                     must be up and in both"
                );
            }
            tokio::time::sleep(RETRY).await;
        };
        if let Some(floor) = rejoin {
            tracing::warn!(
                "the control plane's directory is empty and the cluster has a log: rejoining as a learner"
            );
            // (longer than an election takes, `Config::election_ms`: 10 s by default)
            let patience = 5 * self.lease;
            let mut say = crate::clock::tokio_now() + patience;
            loop {
                // (asked of every node: it took no leader's entries yet, and may know of none)
                let last = {
                    use openraft::async_runtime::watch::WatchReceiver;
                    self.raft.metrics().borrow_watched().last_log_index
                };
                let clear = Msg::Clear(self.id, last);
                // (whoever leads may be a node the operator's list alone names)
                let mut all: BTreeSet<u64> = others.iter().copied().collect();
                let listed = (self.listed)().unwrap_or_default();
                all.extend(listed.into_iter().filter(|v| *v != self.id));
                let asks = (all.iter()).map(|&to| self.call::<Option<VoteOf<Types>>>(to, &clear));
                let answers = futures::future::join_all(asks).await;
                let leader = clearer(answers.into_iter().flatten().flatten(), floor);
                self.clears.fetch_add(1, Ordering::Relaxed);
                self.unclear
                    .fetch_add(leader.is_none() as u64, Ordering::Relaxed);
                if due(leader.is_none(), patience, &mut say) {
                    let term = floor.leader_id().term;
                    tracing::warn!(
                        "rejoining the control plane waits for a leader: none of nodes {all:?} \
                         leads at term {term} or above (a majority of the voters must be up \
                         without this one, which votes for none until then)"
                    );
                }
                if let Some(leader) = leader {
                    *self.gate.lock() = Gate::Floor {
                        floor,
                        leader: Some(leader),
                    };
                    let to = leader.leader_id().node_id;
                    let rejoin = self.call::<Option<bool>>(to, &Msg::Rejoin(self.id));
                    if rejoin.await == Some(Some(true)) {
                        break;
                    }
                    self.rejoins_failed.fetch_add(1, Ordering::Relaxed);
                }
                tokio::time::sleep(RETRY).await;
            }
        } else {
            // (refused if it initialized before a stop: then there is nothing to do)
            // (a learner is in no first entry: refused, and the leader adds it, `reconcile`)
            let _ = self
                .raft
                .initialize(
                    self.first
                        .iter()
                        .map(|&id| (id, None))
                        .collect::<BTreeMap<u64, Rejoins>>(),
                )
                .await;
            // A vote it forgot is not given again lower: it votes and takes entries at the
            // floor and above, and stands for no election, until its own vote is there. (The
            // node of the newest vote is there at once, and stands.)
            let gate = *self.gate.lock();
            if let Gate::Fresh(floor) = gate {
                let at =
                    move |m: &openraft::RaftMetrics<Types>| m.vote.leader_id() >= floor.leader_id();
                let _ = self
                    .raft
                    .wait(None)
                    .metrics(at, "its vote at the floor")
                    .await;
            }
        }
        let first = match rejoin {
            None => self.has_a_copy(&db),
            Some(_) => Ok(()),
        };
        // (if the mark cannot be cleared, gated still, and so again at the next start)
        let cleared = first.and_then(|()| set_rejoining(&db, false));
        if cleared
            .inspect_err(|e| tracing::error!("the control plane: {e:#}"))
            .is_ok()
        {
            // (reported rejoining till it says as what, though it votes from here on)
            self.unsaid.store(rejoin.is_some(), Ordering::Release);
            *self.gate.lock() = Gate::Open;
            self.raft.runtime_config().elect(true);
            if rejoin.is_some() {
                // (the answer comes once the promotion is committed, which the other voters
                // may do alone: said once this node's own log has it a voter, or a learner
                // no rejoin marked)
                let me = self.id;
                let has_its_role = move |m: &openraft::RaftMetrics<Types>| {
                    role(m.membership_config.membership(), me).is_some()
                };
                let wait = self.raft.wait(None);
                // (an error is a raft that stopped: not said, and counted as rejoining)
                let named = wait.metrics(has_its_role, "its role after the rejoin");
                if let Ok(m) = named.await {
                    // (the role waited for, not one read again: a rejoin the leader takes twice
                    // makes the voter a learner for a moment more)
                    let role = role(m.membership_config.membership(), me).unwrap_or_default();
                    // (cleared before it is said: whoever read the line reads 0)
                    self.unsaid.store(false, Ordering::Release);
                    tracing::warn!("rejoined the control plane as {role}");
                }
            }
        }
    }

    /// `to`'s answer to `msg`, if it gave one in time.
    fn call<A: DeserializeOwned>(
        &self,
        to: u64,
        msg: &Msg,
    ) -> impl Future<Output = Option<A>> + use<A, T> {
        let sent = self.wire.send(to, encode(msg), Some(PATIENCE));
        async move {
            let answer = tokio::time::timeout(PATIENCE, sent).await;
            let answer = answer.map_err(anyhow::Error::from).flatten();
            answer.and_then(|b| decode(&b)).ok()
        }
    }

    /// Refuses what a gated node does not take (`Gate`): a vote asked for (`ask`) or a
    /// leader's entries, of `vote`.
    fn admits(&self, vote: &VoteOf<Types>, ask: bool) -> anyhow::Result<()> {
        let gate = *self.gate.lock();
        anyhow::ensure!(admitted(gate, vote, ask), "rejoining ({gate:?}): not taken");
        Ok(())
    }

    /// `Msg::Clear` from node `id`, whose log goes as far as `last`: this leader's vote; None
    /// if it does not lead, or if its replication to the node went further (it hands its
    /// leadership on).
    async fn clear_local(&self, id: u64, last: Option<u64>) -> Option<VoteOf<Types>> {
        let (leads, vote, ahead) = {
            use openraft::async_runtime::watch::WatchReceiver;
            let metrics = self.raft.metrics();
            let m = metrics.borrow_watched();
            let matched = m
                .replication
                .as_ref()
                .and_then(|r| r.get(&id).cloned().flatten());
            let ahead = matched.map(|l| l.index()) > last;
            (m.current_leader == Some(self.id), m.vote, ahead)
        };
        if !leads {
            return None;
        }
        if !ahead {
            // (its replication had backed off while the node refused appends, gated: it goes
            // at once now that the node takes them, not after the backoff)
            let _ = self.raft.trigger().reset_backoff([id]).await;
            return Some(vote);
        }
        // (to another voter: a leader re-elected keeps none of its replication, but one that
        // leads already starts no election of its own)
        if let Some(to) = handoff(&self.log_voters(), self.id, id) {
            self.handoffs.fetch_add(1, Ordering::Relaxed);
            let _ = self.raft.trigger().transfer_leader(to).await;
            return None;
        }
        // Limitation: none to hand it to (a cluster of two, where the node votes for no one): the
        // replication to it starts from nothing, once, which the history test saw race a purge
        // in clusters of more. Move to a hand-off the receiver takes if two-node clusters
        // matter.
        let reset = self.raft.trigger().allow_next_revert(&id, true).await;
        reset.ok().and_then(|r| r.ok()).map(|_| vote)
    }

    /// WipedVoter's Demote, Check and Promote for node `id`, by the leader; None if this node
    /// is not the leader. Each step is the library's membership change, and asked again the
    /// whole is done again, by whoever leads then: a node whose answer was lost is made a
    /// learner again, and a promotion is made on what this leader saw (`MC_wiped_promoted_early`
    /// is a promotion before the learner holds the log).
    async fn rejoin_local(&self, id: u64) -> anyhow::Result<Option<bool>> {
        // (of the config's nodes, or of the log's: a node a newer list added)
        let logged = || {
            use openraft::async_runtime::watch::WatchReceiver;
            let m = self.raft.metrics();
            let m = m.borrow_watched();
            m.membership_config.membership().get_node(&id).is_some()
        };
        anyhow::ensure!(
            id != self.id && (self.nodes.contains(&id) || logged()),
            "{id} is no other node of this cluster"
        );
        // (the role read, and every step made, under the lock: an operator's demotion of the
        // node meanwhile is not undone by its promotion)
        let Ok(_alone) = tokio::time::timeout(PATIENCE / 2, self.changing.lock()).await else {
            return Ok(None);
        };
        let (voter, at) = {
            use openraft::async_runtime::watch::WatchReceiver;
            use openraft::vote::RaftLeaderId;
            let metrics = self.raft.metrics();
            let m = metrics.borrow_watched();
            let membership = m.membership_config.membership();
            // (a voter, or one demoted by a rejoin before this one whose answer was lost)
            let voter = membership.voter_ids().any(|v| v == id)
                || membership.get_node(&id) == Some(&Some(true));
            (
                voter,
                m.vote
                    .is_committed()
                    .then(|| m.vote.leader_id().to_committed()),
            )
        };
        // (a node that does not lead is told so by the library's first change, and does none)
        let Some(at) = at else { return Ok(None) };
        self.rejoin_at(id, voter, at).await
    }

    /// `rejoin_local`'s steps, as of what it read under leader `at`: each membership change
    /// only while `at` is still the leader. A handler's future is dropped at `PATIENCE`, and
    /// the change it asked for goes on in the library: one that outlived its leadership would
    /// make a node promoted since a learner again, for good.
    /// A learner (one the log never made a voter, or demoted) rejoins as a learner: it is
    /// added again, and answered once it holds the log; only a voter is promoted, so that a
    /// wiped learner does not take a place the fixed set does not give it.
    async fn rejoin_at(
        &self,
        id: u64,
        voter: bool,
        at: openraft::type_config::alias::CommittedLeaderIdOf<Types>,
    ) -> anyhow::Result<Option<bool>> {
        let still = || {
            [openraft::Precondition::CommittedLeaderId {
                committed_leader_id: at,
            }]
        };
        let one = BTreeSet::from([id]);
        // Demote: what it answers counts for nothing while it has not the log. (Kept a
        // learner: a leader after this one sends it the log, so it learns whom to ask. Marked
        // first, so that a leader after this one, its answer lost, promotes it too.)
        if voter && self.log_voters().contains(&id) {
            let mark = ChangeMembers::SetNodes(BTreeMap::from([(id, Some(true))]));
            if changed(self.raft.change_membership_if(mark, true, still()).await)?.is_none() {
                return Ok(None);
            }
            let demote = ChangeMembers::RemoveVoters(one.clone());
            let removed = self.raft.change_membership_if(demote, true, still());
            if changed(removed.await)?.is_none() {
                return Ok(None);
            }
        }
        let mark = voter.then_some(true);
        let Some(added) = changed(self.raft.add_learner(id, mark, false).await)? else {
            return Ok(None);
        };
        // Check: it holds this leader's log, as far as the entry that made it a learner
        let held = self.raft.wait(Some(PATIENCE / 2));
        held.replication(id, Some(added.log_id.index()), u64::MAX)
            .await?;
        if !voter {
            return Ok(Some(true));
        }
        // Promote
        let promote = ChangeMembers::AddVoterIds(one);
        let promoted = self.raft.change_membership_if(promote, false, still());
        Ok(changed(promoted.await)?.map(|_| true))
    }

    /// The voters of the log, as this node has it (its membership's, committed or not: the
    /// library's leader counts by the newest).
    fn log_voters(&self) -> BTreeSet<u64> {
        use openraft::async_runtime::watch::WatchReceiver;
        let m = self.raft.metrics();
        let m = m.borrow_watched();
        m.membership_config.membership().voter_ids().collect()
    }

    /// Whether this node, leading, has heard from node `id` within the election range's end
    /// (the lease: a follower that long unheard from is taken for one that may be down).
    fn heard(&self, id: u64) -> bool {
        use openraft::async_runtime::watch::WatchReceiver;
        let m = self.raft.metrics();
        let m = m.borrow_watched();
        let last = (m.heartbeat.as_ref()).and_then(|h| h.get(&id).copied().flatten());
        last.is_some_and(|t| openraft::Instant::elapsed(&*t) <= self.lease)
    }

    /// The voters and learners of the log, as this node has it, and the leader it knows of.
    pub fn members(&self) -> Members {
        use openraft::async_runtime::watch::WatchReceiver;
        let (voters, learners, rejoining) = {
            let m = self.raft.metrics();
            let m = m.borrow_watched();
            let membership = m.membership_config.membership();
            let voters: Vec<u64> = membership.voter_ids().collect();
            let learners: Vec<u64> = membership.non_write_voter_ids().collect();
            let marked = |id: &&u64| membership.get_node(id) == Some(&Some(true));
            let rejoining = learners.iter().filter(marked).copied().collect();
            (voters, learners, rejoining)
        };
        Members {
            voters,
            learners,
            rejoining,
            leader: self.leader(),
        }
    }

    /// Whether the log makes this node a voter.
    pub fn votes(&self) -> bool {
        self.log_voters().contains(&self.id)
    }

    /// The leader's step of `reconcile`: every node of `nodes` (the cluster's list) that the
    /// log has neither as a voter nor as a learner is added as a learner, one at a time, and a
    /// learner the list no longer names is removed, unless it is a voter that rejoins (marked:
    /// `Rejoins`), and only by an operator's list (`listed`): a node's own config may be behind
    /// the list that added it (Reconcile, crates/models/src/control.rs).
    /// Limitation: a cluster that never had an operator's list keeps a learner taken out of every
    /// config, until it is given one (`leader0-node place`). And a leader on an operator's list older than another's does remove what the
    /// newer added, until it learns that list (the next repair) and adds it again. A voter the list leaves out stays one
    /// here: an operator changes the voters (`change`), or `replace_voter`. Nothing if this node does not lead; each change only while it still leads
    /// (`change_membership_if`). Called after every confirmation of the node's copy, and given up
    /// after `PATIENCE` (a leader cut off from the voters commits nothing): a change refused or
    /// given up is made by a later call.
    pub async fn reconcile(&self, nodes: &BTreeSet<u64>, listed: bool) -> anyhow::Result<()> {
        let Some(at) = self.led_at() else {
            return Ok(());
        };
        // (another change of the membership under way: the next call)
        let Ok(_alone) = self.changing.try_lock() else {
            return Ok(());
        };
        let still = [openraft::Precondition::CommittedLeaderId {
            committed_leader_id: at,
        }];
        let (known, gone): (BTreeSet<u64>, BTreeSet<u64>) = {
            use openraft::async_runtime::watch::WatchReceiver;
            let m = self.raft.metrics();
            let m = m.borrow_watched();
            let membership = m.membership_config.membership();
            let known = membership.nodes().map(|(&id, _)| id).collect();
            let gone = (membership.non_write_voter_ids())
                .filter(|id| {
                    listed && !nodes.contains(id) && membership.get_node(id) != Some(&Some(true))
                })
                .collect();
            (known, gone)
        };
        let change = if let Some(&id) = nodes.iter().find(|id| !known.contains(id)) {
            tracing::info!("node {id} joins the control plane as a learner");
            ChangeMembers::AddNodes(BTreeMap::from([(id, None)]))
        } else if !gone.is_empty() {
            tracing::info!("learners {gone:?} leave the control plane with the list");
            ChangeMembers::RemoveNodes(gone)
        } else {
            return Ok(());
        };
        let changed = self.raft.change_membership_if(change, true, still);
        tokio::time::timeout(PATIENCE, changed).await??;
        Ok(())
    }

    /// The leader's replacement of a voter with no operator (`NodeConfig::replace_voters_after_ms`;
    /// the VoterSwap model, crates/models/src/voter_swap.rs), called after every confirmation
    /// of the node's copy: a voter it has not heard from for `grace`, or that the operator's
    /// list (`by_list`) leaves out, gives its place to a learner of the `list` (id, failure
    /// domain), as `voters --replace` does (`change_local`, whose rules it goes by). What it
    /// did, if anything. A step a deposed leader left undone is the next one's
    /// (`voter_to_replace`).
    pub async fn replace_voter(
        &self,
        list: &BTreeMap<u64, String>,
        by_list: bool,
        grace: Duration,
    ) -> anyhow::Result<Option<VoterChange>> {
        use openraft::async_runtime::watch::WatchReceiver;
        let Some(term) = self.led_term() else {
            return Ok(None);
        };
        // (a voter this leader never heard from is silent since it leads, as first seen here)
        let now = crate::clock::tokio_now();
        let led = now - self.leads_since(term, now);
        // (nor does a list take a vote sooner: a leader that has just started may go by one
        // older than its peers', which it learns within the grace, three probes of them at least)
        let by_list = by_list && led > grace;
        let (voters, rejoin, silent, spare) = {
            let m = self.raft.metrics();
            let m = m.borrow_watched();
            let membership = m.membership_config.membership();
            let marked = |id: &u64| membership.get_node(id) == Some(&Some(true));
            let quiet = |id: u64| {
                let last = (m.heartbeat.as_ref()).and_then(|h| h.get(&id).copied().flatten());
                last.map(|t| openraft::Instant::elapsed(&*t))
            };
            // (a voter that rejoins is one: it is a learner until it holds the log)
            let (rejoin, learners): (BTreeSet<u64>, BTreeSet<u64>) =
                (membership.non_write_voter_ids()).partition(marked);
            let voters: BTreeSet<u64> = membership.voter_ids().collect();
            let silent = |&id: &u64| id != self.id && quiet(id).map_or(led, |q| q.min(led)) > grace;
            let silent: BTreeSet<u64> = (voters.union(&rejoin).copied()).filter(silent).collect();
            let holds = |id: &u64| {
                let at = m
                    .replication
                    .as_ref()
                    .and_then(|r| r.get(id).cloned().flatten());
                at.map(|l| l.index) >= m.last_applied.as_ref().map(|l| l.index)
            };
            let spare = (learners.into_iter())
                .filter(|&id| quiet(id).is_some_and(|q| q <= self.lease))
                .filter(holds)
                .collect();
            (voters, rejoin, silent, spare)
        };
        let change = voter_to_replace(&voters, &rejoin, &silent, &spare, list, by_list);
        let Some(change) = change else {
            return Ok(None);
        };
        // (given up as an operator's is, `ask`: a step done is done, and the next call goes on)
        let done = tokio::time::timeout(PATIENCE, self.change_by(change, true)).await??;
        let done = done
            .transpose()
            .map_err(|why| anyhow::anyhow!("{change:?} refused: {why}"))?;
        Ok(done.map(|_| change))
    }

    /// When this node, leading in `term`, was first seen to by `replace_voter`: `now`, if by this.
    fn leads_since(&self, term: u64, now: tokio::time::Instant) -> tokio::time::Instant {
        let mut led = self.led_since.lock();
        let first = led.filter(|l| l.0 == term).unwrap_or((term, now));
        led.insert(first).1
    }

    /// The leader this node is, as of its committed vote: None if it does not lead.
    fn led_at(&self) -> Option<openraft::type_config::alias::CommittedLeaderIdOf<Types>> {
        use openraft::async_runtime::watch::WatchReceiver;
        use openraft::vote::RaftLeaderId;
        self.led_term()?;
        let m = self.raft.metrics();
        let m = m.borrow_watched();
        (m.vote.is_committed()).then(|| m.vote.leader_id().to_committed())
    }

    /// An operator's change of the voters (`VoterChange`), from any node: Ok(Ok(the leader's
    /// voters and learners after it)) once the log holds it; Ok(Err(why)) if the leader refused it and changed nothing; Err if no leader
    /// answered in time (it may be done yet: asked again, what is done is answered done).
    pub async fn change(&self, c: VoterChange) -> anyhow::Result<Result<Members, String>> {
        let msg = Msg::Change(c);
        self.ask(&msg, || self.change_local(c)).await
    }

    async fn change_local(
        &self,
        c: VoterChange,
    ) -> anyhow::Result<Option<Result<Members, String>>> {
        self.change_by(c, false).await
    }

    /// `change` on the leader; None if this node does not lead, or the library has another
    /// change under way, or this leader was deposed between two steps: `ask` asks again, of
    /// whoever leads then. Each step is one voter (Voters' `one_at_a_time`; the library makes a
    /// change of one voter in one entry, and refuses one while another is under way), made only
    /// once this leader has committed an entry of its own term (Voters' `own_term`:
    /// `ensure_linearizable` waits for it, and the library refuses a change before it,
    /// `UncommittedLeaderLog`), and only while it still leads (`change_membership_if`). A step
    /// the log already holds is skipped: a change asked again after leadership went between its
    /// steps, or of the leader itself (it steps down once demoted), is answered done.
    /// `alone`: the leader's own (`replace_voter`), with no operator.
    async fn change_by(
        &self,
        c: VoterChange,
        alone: bool,
    ) -> anyhow::Result<Option<Result<Members, String>>> {
        // (not the leader, or no longer by the time it reads its vote)
        let read = led(self.raft.ensure_linearizable(ReadPolicy::ReadIndex).await)?;
        let Some(at) = read.and_then(|_| self.led_at()) else {
            return Ok(None);
        };
        // (one change at a time, each read as the membership is under it: `changing`)
        let Ok(_alone) = tokio::time::timeout(PATIENCE / 2, self.changing.lock()).await else {
            return Ok(None);
        };
        let m = self.members();
        let (voters, learners, rejoining) = (m.voters, m.learners, m.rejoining);
        let refused = |why: String| Ok(Some(Err(why)));
        let (promote, demote) = match c {
            VoterChange::Promote(id) => (Some(id), None),
            VoterChange::Demote(id) => (None, Some(id)),
            VoterChange::Replace { dead, with } if dead == with => {
                return refused(format!("node {dead} cannot replace itself"));
            }
            VoterChange::Replace { dead, with } => (Some(with), Some(dead)),
        };
        // (a replacement whose promotion is to do replaces a voter, or one that rejoins: a
        // learner named is a mistake, not a demotion done)
        if let VoterChange::Replace { dead, with } = c
            && !voters.contains(&with)
            && !voters.contains(&dead)
            && !self.marked(dead)
        {
            return refused(format!("node {dead} is no voter"));
        }
        // (done already: skipped)
        let promote = promote.filter(|id| !voters.contains(id));
        let demote = demote.filter(|id| !learners.contains(id) || self.marked(*id));
        if let Some(id) = promote
            && !learners.contains(&id)
        {
            return refused(format!("node {id} is no learner"));
        }
        if let Some(id) = demote {
            if !voters.contains(&id) && !learners.contains(&id) {
                return refused(format!("node {id} is no voter"));
            }
            // (the voters left after the whole change, of the nodes the membership has)
            // (one that rejoins takes no vote with it: the leader, giving up on it, counts the
            // others that rejoin as the voters they will be. An operator is told of the two left)
            let others = match alone && rejoining.contains(&id) {
                true => rejoining.len() - 1,
                false => 0,
            };
            let left =
                voters.len() + promote.is_some() as usize + others - voters.contains(&id) as usize;
            let nodes = self.nodes.len().max(voters.len() + learners.len());
            if left == 0 || (nodes >= 3 && left < 3) {
                return refused(format!(
                    "demoting node {id} would leave {left} voters: at least 3 in a cluster of 3 \
                     nodes or more (promote a learner first, or replace it)"
                ));
            }
        }
        let still = || {
            [openraft::Precondition::CommittedLeaderId {
                committed_leader_id: at,
            }]
        };
        // (the steps, each one voter, each committed before the next)
        let mut steps = Vec::new();
        if let Some(id) = promote {
            // (a learner that holds the leader's log: a voter that lags holds back every commit
            // it counts in)
            let last = {
                use openraft::async_runtime::watch::WatchReceiver;
                self.raft.metrics().borrow_watched().last_log_index
            };
            // (and answers now: one down that held the log when it went would be a voter
            // that answers nothing. Asked first, and the wait half the asker's patience, so
            // that the refusal reaches it)
            let held = self.raft.wait(Some(PATIENCE / 2));
            if !self.heard(id) || held.replication(id, last, u64::MAX).await.is_err() {
                return refused(format!(
                    "learner {id} does not hold the leader's log (is it up?)"
                ));
            }
            steps.push((
                ChangeMembers::AddVoterIds(BTreeSet::from([id])),
                "promoted to a voter",
            ));
        }
        if let Some(id) = demote {
            // (first no mark of a rejoin it once made, so that wiped it rejoins a learner: a
            // step left undone after it is a voter's demotion, asked again)
            let unmark = ChangeMembers::SetNodes(BTreeMap::from([(id, None)]));
            let remove = ChangeMembers::RemoveVoters(BTreeSet::from([id]));
            let marked = self.marked(id).then_some((unmark, "unmarked"));
            let voter = voters
                .contains(&id)
                .then_some((remove, "demoted to a learner"));
            steps.extend(marked.into_iter().chain(voter));
        }
        // (a step not made, its leader deposed or another change under way: none after it,
        // and the change is asked again, `ask`)
        let mut made = true;
        for (change, what) in steps {
            if made {
                let step = self.raft.change_membership_if(change, true, still()).await;
                made = changed(step)?.is_some();
                made.then(|| tracing::warn!("the control plane's voters: {c:?}, {what}"));
            }
        }
        Ok(made.then(|| Ok(self.members())))
    }

    /// Whether the log marks node `id` as a voter that rejoins (`Rejoins`).
    fn marked(&self, id: u64) -> bool {
        use openraft::async_runtime::watch::WatchReceiver;
        let m = self.raft.metrics();
        let m = m.borrow_watched();
        m.membership_config.membership().get_node(&id) == Some(&Some(true))
    }

    /// Refuses a vote's or a leader's message that is another node's than its sender's: with it any
    /// peer could stand, or lead, as any other.
    fn own(from: u64, vote: &VoteOf<Types>) -> anyhow::Result<()> {
        let node = vote.leader_id().node_id;
        anyhow::ensure!(node == from, "{from} speaks for {node}");
        Ok(())
    }

    /// Peer `from`'s message (whatever `Wire::send` carried; `from` as its connection was
    /// authenticated), and the answer to send back.
    pub async fn receive(&self, from: u64, msg: Bytes) -> anyhow::Result<Bytes> {
        let answer = async {
            let (msg, state) = split(&msg)?;
            let snapshot = matches!(msg, Msg::Snapshot(..));
            anyhow::ensure!(snapshot || state.is_empty(), "bytes after a message");
            Ok(match msg {
                Msg::Append(rpc) => {
                    Self::own(from, &rpc.vote)?;
                    self.admits(&rpc.vote, false)?;
                    encode(
                        &self
                            .raft
                            .append_entries(rpc)
                            .await?
                            .map_err(StreamAppendError::from),
                    )
                }
                Msg::Vote(rpc) => {
                    Self::own(from, &rpc.vote)?;
                    self.admits(&rpc.vote, true)?;
                    encode(&self.raft.vote(rpc).await?)
                }
                // (a node that stands for no election, rejoining, takes no leadership either:
                // the library's transfer stands whatever `enable_elect` says; and only from
                // the leader that hands it on, which any peer could otherwise depose)
                Msg::Transfer(req) => {
                    let leader = req.from_leader().leader_id().node_id;
                    anyhow::ensure!(leader == from, "{from} hands on {leader}'s leadership");
                    self.admits(req.from_leader(), true)?;
                    encode(&self.raft.handle_transfer_leader(req).await?)
                }
                Msg::Snapshot(vote, meta) => {
                    Self::own(from, &vote)?;
                    self.admits(&vote, false)?;
                    // (refused here, for its sender: the library would stop for good on a
                    // snapshot its state machine cannot install; one of a state this build
                    // does not serve is installed, and stops the plane: `install_snapshot`)
                    StateOf::<T>::read(state)
                        .map_err(anyhow::Error::msg)
                        .context("a snapshot that is no state")?;
                    let snapshot = state.to_vec();
                    encode(
                        &self
                            .raft
                            .install_full_snapshot(vote, Snapshot { meta, snapshot })
                            .await?,
                    )
                }
                Msg::Propose(c) => encode(&self.write_local(c).await?),
                // A leader answers only after a majority has answered it since the question: one
                // that was deposed without knowing cannot (the KeyLease model, Answer).
                Msg::ReadIndex => encode(&self.read_index_local().await?),
                Msg::Probe => {
                    use openraft::async_runtime::watch::WatchReceiver;
                    let m = self.raft.metrics();
                    let m = m.borrow_watched();
                    let gated = matches!(*self.gate.lock(), Gate::Shut | Gate::Floor { .. });
                    let voters: Vec<u64> = match m.last_log_index {
                        Some(_) => m.membership_config.membership().voter_ids().collect(),
                        None => self.first.iter().copied().collect(),
                    };
                    encode(&(m.vote, m.last_log_index, gated, voters))
                }
                // (a node asks for itself alone: a demotion of another, late or replayed, could
                // leave a healthy voter a learner)
                Msg::Rejoin(id) | Msg::Clear(id, _) if id != from => {
                    bail!("{from} asks for {id}")
                }
                Msg::Rejoin(id) => encode(&self.rejoin_local(id).await?),
                Msg::Change(c) => encode(&self.change_local(c).await?),
                Msg::Clear(id, last) => encode(&self.clear_local(id, last).await),
            })
        };
        tokio::time::timeout(PATIENCE, answer).await?
    }

    /// The Ask of crates/models/src/control.rs's `Propose`, on the leader: the answer, or None
    /// if this node is not the leader and appended nothing (`ask` asks again). An entry the
    /// library discarded (another leader's log took its place here) is said as such a None,
    /// but it may be committed yet, through a node that holds it: it is an error here,
    /// `DISCARDED`, which `propose` asks again on, on the node that asked.
    async fn write_local(&self, c: Command) -> anyhow::Result<Option<Result<(), String>>> {
        let written = self.raft.client_write(c).await;
        if let Err(RaftError::APIError(ClientWriteError::LogEntryDiscarded(f))) = &written {
            bail!("{DISCARDED} ({f})");
        }
        Ok(led(written)?.map(|done| done.data))
    }

    async fn read_index_local(&self) -> anyhow::Result<Option<u64>> {
        let read = self.raft.ensure_linearizable(ReadPolicy::ReadIndex).await;
        Ok(led(read)?.map(|id| id.index()))
    }

    /// The leader's answer to `msg`, this node's own if it is the leader. A node that says it
    /// is not the leader did nothing, and the question is asked again of whoever is by then.
    async fn ask<A, F, Fut>(&self, msg: &Msg, mut local: F) -> anyhow::Result<A>
    where
        A: DeserializeOwned,
        F: FnMut() -> Fut,
        Fut: std::future::Future<Output = anyhow::Result<Option<A>>>,
    {
        let mut encoded = None;
        let answered = async {
            loop {
                let answer = match self.leader() {
                    Some(id) if id == self.id => local().await?,
                    Some(id) => {
                        let bytes = encoded.get_or_insert_with(|| encode(msg)).clone();
                        decode::<Option<A>>(&self.wire.send(id, bytes, Some(PATIENCE)).await?)?
                    }
                    None => None,
                };
                if let Some(answer) = answer {
                    return Ok(answer);
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::time::timeout(PATIENCE, answered).await?
    }

    /// Commits `c`, from any node. Ok(Ok(())) once it is committed and applied on the leader;
    /// Ok(Err(why)) if the state refused it, which is committed too and changes nothing; Err
    /// if no leader took it in time: it may be committed yet, now or later.
    ///
    /// An entry the library discarded (`DISCARDED`) is asked again once, here, while the
    /// caller waits: done is done, and a refusal, which may be of the first time's doing, is an
    /// Err, as a second discard is (`Propose`'s `AskAgain`; `MC_propose_reask` trusted the
    /// refusal, `MC_propose_unknown` asked no more). Not on the leader that discarded it: its
    /// ask would go on after this one gave up.
    pub async fn propose(&self, c: Command) -> anyhow::Result<Result<(), String>> {
        let msg = Msg::Propose(c.clone());
        let first = self.ask(&msg, || self.write_local(c.clone())).await;
        match first {
            Err(e) if format!("{e:#}").contains(DISCARDED) => {
                match self.ask(&msg, || self.write_local(c.clone())).await? {
                    Ok(()) => Ok(Ok(())),
                    Err(why) => bail!(
                        "{DISCARDED}, and may be committed yet: asked again, it is refused \
                         ({why}), which may be of its first time"
                    ),
                }
            }
            answer => answer,
        }
    }

    /// the KeyLease model's Ask, Answer and Apply for this node: note the time, ask the leader how
    /// far the log is committed, wait until this node has applied that far, and only then tell
    /// the plane its copy was good as of the question. Err: no leader answered, and the plane
    /// is left as it was (its lease then runs out by itself).
    pub async fn confirm(&self) -> anyhow::Result<()> {
        let asked = crate::clock::tokio_now();
        let index: u64 = self
            .ask(&Msg::ReadIndex, || self.read_index_local())
            .await?;
        self.raft
            .wait(Some(PATIENCE))
            .applied_index_at_least(Some(index), "confirm")
            .await?;
        let state = self.applied.lock().state.clone();
        self.plane.confirmed(asked, state);
        if self.wiped.load(Ordering::Acquire)
            && let Some(db) = self.db.upgrade()
        {
            self.has_a_copy(&db)?;
        }
        Ok(())
    }

    /// The node is `wiped` no longer, once that is on disk.
    fn has_a_copy(&self, db: &redb::Database) -> anyhow::Result<()> {
        no_longer_wiped(db)?;
        self.wiped.store(false, Ordering::Release);
        Ok(())
    }

    /// Whether this node found its directory empty and has not said it rejoined (`Gate`,
    /// WipedVoter): it neither votes nor stands until a leader answers its rejoin, and says
    /// rejoined once its own log names it.
    pub fn rejoining(&self) -> bool {
        // (the gate first: `settle` sets `unsaid` before it opens it)
        *self.gate.lock() != Gate::Open || self.unsaid.load(Ordering::Acquire)
    }

    /// What is suspended of a stream as a node that has confirmed no copy since it started
    /// has to take it (the Suspend model, `disk` and `wiped`): everything, of a prefix that its
    /// own log had suspended as it started, and of every stream if its directory was found
    /// empty, unless most nodes have said that they know of no log either: a first start, where
    /// clients are served before every node is up. (Taken for one: a cluster that lost most
    /// nodes' directories at once, heard by none that has one.) (It applied nothing that was not
    /// in its log on disk first, so it has whatever it said it goes by: `durable`.)
    pub fn suspended_unconfirmed(&self, stream: &str) -> Option<Level> {
        let wiped =
            self.wiped.load(Ordering::Acquire) && *self.cluster_has_log.lock() != Some(false);
        let was = |p: &String| stream.starts_with(p.as_str());
        (wiped || self.suspended.iter().any(was)).then_some(Level::Reads)
    }

    /// The state as this node has applied it.
    pub fn state(&self) -> Arc<StateOf<T>> {
        self.applied.lock().state.clone()
    }

    /// The leader this node knows of. None also once this node's part has stopped: the library
    /// stops for good on an error of its log or its vote (an `fdatasync` that failed), and the
    /// leader it knew then is no news.
    pub fn leader(&self) -> Option<u64> {
        use openraft::async_runtime::watch::WatchReceiver;
        let metrics = self.raft.metrics();
        let metrics = metrics.borrow_watched();
        (metrics
            .running_state
            .is_ok()
            .then_some(metrics.current_leader))
        .flatten()
    }

    /// Whether this node's part stopped for good (`leader`): its log or vote failed on disk
    /// (`state.redb`: redb latches the failure, and the library retries nothing), or the node
    /// shuts down. The node goes on serving its streams; `/health` and
    /// `leader0_control_stopped` say it.
    pub fn stopped(&self) -> bool {
        use openraft::async_runtime::watch::WatchReceiver;
        self.raft.metrics().borrow_watched().running_state.is_err()
    }

    /// Stops this node's part, as a failed write of its log or vote does (tests).
    #[cfg(all(test, feature = "enterprise"))]
    pub(crate) async fn stop(&self) {
        self.raft.shutdown().await.unwrap();
    }

    /// The term this node leads the log in, if it does (`leader` is this node, from the same
    /// reading of the library's metrics).
    pub fn led_term(&self) -> Option<u64> {
        use openraft::async_runtime::watch::WatchReceiver;
        let metrics = self.raft.metrics();
        let m = metrics.borrow_watched();
        let leads = m.running_state.is_ok() && m.current_leader == Some(self.id);
        leads.then_some(m.current_term)
    }

    /// How long the library has waited for the oldest commit of its log or vote under way
    /// (`Commits`), None if none is: it waits for it before anything else, an election's timer
    /// too (`leader0_control_commit_wait_seconds`).
    pub fn commit_wait(&self) -> Option<Duration> {
        self.committing.since().map(crate::clock::elapsed)
    }

    /// What this node's part is doing, for a test that failed or an operator's question: the
    /// library's term, vote, log and leader as it reads them, the membership, how far the
    /// leader's replication to each peer went, the gate, and how its rejoin went.
    pub fn diagnosis(&self) -> String {
        use openraft::async_runtime::watch::WatchReceiver;
        let metrics = self.raft.metrics();
        let m = metrics.borrow_watched();
        let matched: Vec<String> = (m.replication.iter().flatten())
            .map(|(id, l)| format!("{id}:{:?}", l.as_ref().map(|l| l.index())))
            .collect();
        let membership = m.membership_config.membership();
        let voters: Vec<u64> = membership.voter_ids().collect();
        let learners: Vec<u64> = membership.non_write_voter_ids().collect();
        let n = |a: &AtomicU64| a.load(Ordering::Relaxed);
        format!(
            "node {} {:?} term {} vote {} last {:?} committed {:?} leader {:?} voters {voters:?} \
             learners {learners:?} matched [{}] gate {:?} clears {} unclear {} rejoins_failed {} \
             handoffs {} committing {:?}",
            self.id,
            m.state,
            m.current_term,
            m.vote,
            m.last_log_index,
            m.cluster_committed.map(|l| l.index()),
            m.current_leader,
            matched.join(" "),
            *self.gate.lock(),
            n(&self.clears),
            n(&self.unclear),
            n(&self.rejoins_failed),
            n(&self.handoffs),
            self.commit_wait(),
        )
    }

    /// A node that drains (SIGTERM, `Node::drain`): its peers no longer reach it, so from here
    /// it neither leads nor stands for an election. Leading, it hands its leadership to
    /// another voter first (`handoff`'s choice, as `clear_local`'s) and waits a quarter of a
    /// lease at most to be told another leads (an answer to its own heartbeat says so); then
    /// its part stops, as a killed node's does, and a node it named that cannot lead leaves
    /// the election to the timer.
    pub async fn leave(&self) {
        if self.led_term().is_some()
            && let Some(to) = handoff(&self.log_voters(), self.id, self.id)
        {
            self.handoffs.fetch_add(1, Ordering::Relaxed);
            let _ = self.raft.trigger().transfer_leader(to).await;
            let quarter = Duration::from_millis(crate::control::CONFIRM_MS);
            let until = crate::clock::tokio_now() + quarter;
            while self.led_term().is_some() && crate::clock::tokio_now() < until {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
        self.shutdown().await;
    }

    /// Stops the node's part: its tasks end and its files are closed before this returns.
    pub async fn shutdown(&self) {
        let settling = self.settling.lock().take();
        if let Some(settling) = settling {
            settling.abort();
            let _ = settling.await; // (its handle on the directory's store let go)
        }
        let _ = self.raft.shutdown().await;
        // (a snapshot's commit under way holds `state.redb` open: the next open of the
        // directory would find it so, `a_second_control_plane_on_a_directory_waits_…`)
        let until = crate::clock::tokio_now() + PATIENCE;
        while self.db.strong_count() > 0 && crate::clock::tokio_now() < until {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        self.held.lock().take(); // (the directory is free for the next open)
    }
}

/// The files: what is read back is what was written and synced, whatever happened to the end
/// of the file, and damage is never read as data.
/// The commands the log's tests commit, of the test's edition (`control::test_edition`): a
/// tenant created, applied once and refused the second time, and `seen` says whether a state
/// holds it (`acme` is the first, `bolt` the second); and a list of one node.
#[cfg(test)]
mod probe {
    use super::*;
    use crate::control::test_edition::Tenanted;

    pub fn command(name: &str) -> Command {
        Command::CreateTenant { id: name.into() }
    }

    pub fn seen(state: &StateOf<Tenanted>, name: &str) -> bool {
        state.tenants().iter().any(|(t, _)| t == name)
    }

    /// How many the state holds.
    pub fn count(state: &StateOf<Tenanted>) -> usize {
        state.tenants().len()
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use crate::control::test_edition::Tenanted;
    use proptest::prelude::*;
    type Machine = super::Machine<Tenanted>;

    type State = StateOf<Tenanted>;

    /// Why: the library's core is a task of tokio's, so a panic in it fails no thread the
    /// panic hook could name, and left a node that answered reads with no control plane
    /// (the design notes, 2.5). The core says why it stopped before it ends
    /// (`running_state`); one that ended with nothing said, or said it panicked, panicked. A
    /// stop or a storage error is not a panic.
    #[tokio::test(start_paused = true)]
    async fn a_core_that_ends_without_saying_why_panicked_and_one_that_stopped_did_not() {
        use openraft::errors::Fatal;
        use openraft::type_config::TypeConfigExt;
        use openraft::{RaftMetrics, WatchSender};
        let said = |why: Option<Fatal<Types>>| {
            let (tx, rx) = Types::watch_channel(RaftMetrics::<Types>::new_initial(1));
            if let Some(why) = why {
                let mut m = RaftMetrics::<Types>::new_initial(1);
                m.running_state = Err(why);
                tx.send(m).unwrap();
            }
            drop(tx);
            core_panicked(rx)
        };
        assert!(said(None).await, "ended with nothing said");
        assert!(said(Some(Fatal::Panicked)).await);
        assert!(!said(Some(Fatal::Stopped)).await);
        // (a core that goes on: no answer)
        let (_tx, rx) = Types::watch_channel(RaftMetrics::<Types>::new_initial(1));
        let running = tokio::time::timeout(Duration::from_millis(50), core_panicked(rx));
        assert!(running.await.is_err());
    }

    /// Why: a runtime that ends with the core running (a node's exit, a test's end) drops the
    /// core's task, which ends with nothing said, as a panic's does; its watcher woke before it
    /// was dropped too and aborted the process (CI's `props_control` test ended in SIGABRT, no
    /// panic reported). A core ended with its runtime is no panic.
    #[test]
    fn a_core_ended_with_its_runtime_is_no_panic() {
        use openraft::RaftMetrics;
        use openraft::type_config::TypeConfigExt;
        use std::sync::atomic::{AtomicBool, Ordering};
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        let said = Arc::new(AtomicBool::new(false));
        let (tx, rx) = Types::watch_channel(RaftMetrics::<Types>::new_initial(1));
        let watcher = said.clone();
        rt.spawn(async move { watcher.store(core_panicked(rx).await, Ordering::SeqCst) });
        rt.block_on(async {
            tokio::task::yield_now().await;
            drop(tx); // (the core's task, dropped first)
            tokio::time::sleep(Duration::from_millis(50)).await;
        });
        drop(rt);
        assert!(
            !said.load(Ordering::SeqCst),
            "a core ended with its runtime panicked"
        );
    }

    /// Why: the header is how a file of another format, or no control-plane file at all, is
    /// refused before a record of it is read. It must name this format, and bytes that do
    /// not begin with it are no file of ours.
    #[test]
    fn the_library_is_given_this_node_s_timeouts_and_snapshot_rule() {
        // Why: a field left to the library's default is a cluster that elects on other
        // timeouts than its operator set, keeps a log it should have purged, or gives a
        // snapshot of megabytes 200 ms. None of the library's defaults is one of these.
        let cfg = Config {
            heartbeat_ms: 71,
            election_ms: (313, 617),
            ..Default::default()
        };
        let c = library_config(&cfg);
        assert_eq!(c.heartbeat_interval, 71);
        assert_eq!((c.election_timeout_min, c.election_timeout_max), (313, 617));
        assert_eq!(
            c.snapshot_policy,
            SnapshotPolicy::LogsSinceLast(SNAPSHOT_EVERY)
        );
        assert_eq!(c.max_in_snapshot_log_to_keep, SNAPSHOT_EVERY);
        assert_eq!(c.purge_batch_size, SNAPSHOT_EVERY);
        assert_eq!(c.install_snapshot_timeout, SNAPSHOT_MS);
        let d = openraft::Config::default();
        assert_ne!(d.max_in_snapshot_log_to_keep, SNAPSHOT_EVERY);
        assert_ne!(d.purge_batch_size, SNAPSHOT_EVERY);
        assert_ne!(d.install_snapshot_timeout, SNAPSHOT_MS);
        assert!(c.validate().is_ok());
    }

    /// Why (review): a store was marked format 4 only for a learner, and a rejoin's mark on a
    /// voter promoted again (no learner left) is a value a node of the release before cannot
    /// read: it failed to decode it rather than refuse the store. Any mark makes format 4.
    #[test]
    fn a_membership_with_a_mark_and_no_learner_is_format_4() {
        type M = openraft::Membership<u64, Rejoins>;
        let voters = || vec![BTreeSet::from([1u64, 2])];
        let marked = M::new(voters(), BTreeMap::from([(1, None), (2, Some(true))])).unwrap();
        assert!(makes_format_4(&marked));
        assert!(!makes_format_4(
            &M::new(voters(), BTreeMap::from([(1, None), (2, None)])).unwrap()
        ));
        let learner = BTreeMap::from([(1, None), (2, None), (3, None)]);
        assert!(makes_format_4(&M::new(voters(), learner).unwrap()));
    }

    /// Why (review): `voter_set` counted the nodes before it put aside an id named twice, and
    /// looped for good once every domain was empty: a config listing a peer twice held a node's
    /// start at 100% CPU. The set is of distinct ids, each once.
    #[test]
    fn a_node_named_twice_is_one_voter_and_the_set_ends() {
        assert_eq!(voter_set(&[(1, "a"), (2, "b"), (2, "b")], None), vec![1, 2]);
        assert_eq!(voter_set(&[(1, "a"), (2, "b"), (2, "c")], None), vec![1, 2]);
        assert_eq!(voter_set(&[(1, "a"), (1, "a"), (1, "a")], Some(5)), vec![1]);
    }

    proptest! {
        /// Why: a cluster's first start names the voters in its log's first entry, which
        /// must be the same on every node: the set is a function of the nodes alone, whatever
        /// order each config lists them in; it holds the count asked for (three by default,
        /// never an even number above two, never more than the nodes) and as many failure
        /// domains as it can, so that a domain lost takes as few voters as it can.
        #[test]
        fn the_voters_are_the_nodes_alone_spread_across_their_domains(
            nodes in prop::collection::btree_map(1u64..40, 0u8..4, 1..9),
            count in prop::option::of(prop::sample::select(vec![3usize, 5])),
            seed in any::<u64>(),
        ) {
            let named: Vec<(u64, String)> = nodes.iter().map(|(&id, &d)| (id, format!("d{d}"))).collect();
            let as_given = |list: &[(u64, String)]| {
                let list: Vec<(u64, &str)> = list.iter().map(|(id, d)| (*id, &**d)).collect();
                voter_set(&list, count)
            };
            let voters = as_given(&named);
            let mut shuffled = named.clone();
            let n = shuffled.len();
            for i in (1..n).rev() {
                shuffled.swap(i, (seed.wrapping_mul(i as u64 + 7) % (i as u64 + 1)) as usize);
            }
            prop_assert_eq!(&as_given(&shuffled), &voters);
            let mut want = count.unwrap_or(3).min(n);
            if want > 2 && want.is_multiple_of(2) { want -= 1; }
            prop_assert_eq!(voters.len(), want);
            prop_assert!(voters.windows(2).all(|w| w[0] < w[1]));
            prop_assert!(voters.iter().all(|v| nodes.contains_key(v)));
            let domains: BTreeSet<u8> = nodes.values().copied().collect();
            let held: BTreeSet<u8> = voters.iter().map(|v| nodes[v]).collect();
            prop_assert_eq!(held.len(), want.min(domains.len()));
        }
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 512, ..ProptestConfig::default() })]
        /// Why: which voter the leader replaces, and with whom, is all that stands between a
        /// node down and a set of voters with no majority up. The VoterSwap model's rules on
        /// any sets: a voter gone alone (silent, one that was rejoining first, or left out by an
        /// operator's list), by a
        /// learner that is up and in the list (`up_only`), of the domain with the fewest of the
        /// voters that stay; of an even set, a swap half made, the demotion alone (`finish`).
        #[test]
        fn a_voter_gone_is_replaced_by_the_rules(
            voters in prop::collection::btree_set(0u64..8, 0..8),
            rejoin in prop::collection::btree_set(0u64..8, 0..3),
            silent in prop::collection::btree_set(0u64..8, 0..4),
            spare in prop::collection::btree_set(0u64..8, 0..5),
            list in prop::collection::btree_map(0u64..8, "[abc]", 0..8),
            by_list: bool,
        ) {
            let rejoin = &rejoin - &voters;
            let all = &voters | &rejoin;
            let spare = &spare - &all;
            let got = voter_to_replace(&voters, &rejoin, &silent, &spare, &list, by_list);
            let gone = |v: &u64| silent.contains(v) || (by_list && !list.contains_key(v));
            let even = all.len() % 2 == 0;
            let able: Vec<u64> = spare.iter().filter(|s| list.contains_key(s)).copied().collect();
            // (that a node stops while it rejoins holds up no other's replacement)
            let first = [&rejoin & &silent, &voters & &silent, all.iter().copied().filter(gone).collect()];
            let first = first.into_iter().find(|s| !s.is_empty()).unwrap_or_default();
            // what `change_local` takes: three voters that hold the log after it, unless it takes
            // the place of none of them
            let taken = |dead: &u64| !voters.contains(dead) || voters.len() + !even as usize > 3;
            let due = all.len() >= 3 && first.first().is_some_and(taken) && (even || !able.is_empty());
            prop_assert_eq!(got.is_some(), due);
            let share = |dead: u64, id: u64| {
                let stay = all.iter().filter(|v| **v != dead);
                stay.filter(|v| list.get(v) == list.get(&id)).count()
            };
            match got {
                None => {}
                Some(VoterChange::Promote(_)) => prop_assert!(false, "a voter added, none gone"),
                Some(VoterChange::Demote(dead)) => {
                    prop_assert!(even && first.contains(&dead));
                }
                Some(VoterChange::Replace { dead, with }) => {
                    prop_assert!(!even && first.contains(&dead));
                    prop_assert!(able.contains(&with));
                    prop_assert!(able.iter().all(|&o| share(dead, with) <= share(dead, o)));
                }
            }
        }
    }

    /// Why: the floor is the newest vote of half the cluster, so that every leader the
    /// wiped node helped elect is at or under it. A node that is itself gated (its directory
    /// lost too, its probe not settled) answers with a vote it does not remember: of five,
    /// two wiped and the term-5 leader out of reach, its answer with those of a deposed term-4
    /// leader and its follower made a floor under term 5, and the deposed leader's entries
    /// were taken. A gated answer counts towards no floor; the node asks again.
    #[test]
    fn a_gated_peer_s_answer_makes_no_floor() {
        let vote = |term, node, committed: bool| {
            let v = openraft::Vote::new(term, node);
            if committed {
                openraft::Vote::new_committed(term, node)
            } else {
                v
            }
        };
        // (the answers of nodes 2 on, each naming every node of `n` its voters, as a cluster
        // where every node votes)
        let told = |answers: &[(VoteOf<Types>, Option<u64>, bool)], others: usize, n: u64| {
            let all: Vec<u64> = (1..=n).collect();
            let answers: Vec<(u64, Probed)> = (answers.iter().zip(2..))
                .map(|(&(v, last, gated), id)| (id, (v, last, gated, all.clone())))
                .collect();
            super::told(
                &answers,
                others,
                &BTreeSet::new(),
                &all.iter().copied().collect(),
            )
        };
        let (x, c) = (vote(0, 2, false), vote(4, 3, true));
        let answers = [(x, None, true), (c, Some(9), false), (c, Some(9), false)];
        assert_eq!(told(&answers, 4, 5), None, "a floor from a gated answer");
        // the same answers with the gated one's flag off: half the cluster, and a floor
        let ungated = [(x, None, false), (c, Some(9), false), (c, Some(9), false)];
        assert_eq!(
            told(&ungated, 4, 5),
            Some(Gate::Floor {
                floor: c,
                leader: None
            })
        );
        // every node gated (a first start of the whole cluster): a first start, no floor
        let fresh = [
            (vote(0, 2, false), None, true),
            (vote(0, 3, false), None, true),
        ];
        assert_eq!(told(&fresh, 2, 3), Some(Gate::Open));
        // one heard, too few answers: ask again
        assert_eq!(told(&[(c, Some(9), false)], 4, 5), None);
        // none heard, but not every node answered: no first start yet
        let pristine = (vote(0, 2, false), Some(0), false);
        assert_eq!(
            told(&[pristine], 2, 3),
            None,
            "a first start on one answer of two"
        );
        assert_eq!(
            told(&[pristine, pristine], 2, 3),
            Some(Gate::Fresh(vote(0, 2, false)))
        );
    }

    /// Why: the floor is the rule that keeps a rejoining node's lost vote from counting for a
    /// leader deposed before the wipe (WipedVoter's gate). A node behind it takes no vote at
    /// all, and entries from the leader that cleared it alone, older or newer leaders not; at
    /// a first start, votes and entries at the floor and above, none below.
    #[test]
    fn a_gated_node_takes_only_what_its_gate_lets_through() {
        let v = |term, node| openraft::Vote::new_committed(term, node);
        let (floor, l) = (v(4, 3), v(5, 1));
        let cleared = Gate::Floor {
            floor,
            leader: Some(l),
        };
        assert!(admitted(cleared, &l, false), "the leader that cleared it");
        assert!(!admitted(cleared, &l, true), "a vote while rejoining");
        for other in [v(4, 3), v(5, 2), v(6, 1)] {
            assert!(!admitted(cleared, &other, false), "entries of {other}");
        }
        for shut in [
            Gate::Shut,
            Gate::Floor {
                floor,
                leader: None,
            },
        ] {
            assert!(
                !admitted(shut, &l, false) && !admitted(shut, &l, true),
                "{shut:?}"
            );
        }
        let fresh = Gate::Fresh(floor);
        assert!(admitted(fresh, &floor, true) && admitted(fresh, &l, false));
        let below = v(3, 9);
        assert!(!admitted(fresh, &below, true) && !admitted(fresh, &below, false));
        assert!(admitted(Gate::Open, &below, true));
    }

    /// Why: a leader whose replication to a rejoining node went further than its log hands
    /// its leadership on, to a voter that can take it: not itself, and not the node rejoining,
    /// which neither votes nor stands (the library then waits an election timeout and steps
    /// down, and may lead again).
    #[test]
    fn a_leader_hands_its_leadership_to_a_voter_that_can_take_it() {
        let voters = BTreeSet::from([1, 2, 3]);
        assert_eq!(handoff(&voters, 1, 2), Some(3));
        assert_eq!(handoff(&voters, 3, 1), Some(2));
        assert_eq!(handoff(&BTreeSet::from([1, 2]), 1, 2), None);
    }

    /// Why: of the leaders that answer `Clear`, the node takes the newest at its floor: an
    /// older one is a leader deposed since, whose entries a newer leader overwrites.
    #[test]
    fn a_rejoining_node_is_cleared_by_the_newest_leader_at_its_floor() {
        let v = |term, node| openraft::Vote::new_committed(term, node);
        let floor = v(4, 3);
        assert_eq!(clearer([v(5, 1), v(7, 2), v(6, 3)], floor), Some(v(7, 2)));
        assert_eq!(clearer([v(3, 1), v(4, 3)], floor), Some(v(4, 3)));
        assert_eq!(clearer([v(3, 1)], floor), None);
    }

    #[test]
    fn another_format_or_v1_dir_is_refused() {
        // format-1 directory (`log` or `snapshot` file) is refused loudly
        for legacy in ["log", "snapshot"] {
            let dir = tempfile::tempdir().unwrap();
            std::fs::write(dir.path().join(legacy), b"pcg-ctl\x01").unwrap();
            assert!(open_db(dir.path()).is_err(), "v1 {legacy} accepted");
        }
        // wrong or missing format key in meta table is refused loudly
        for bad in [None, Some(&[1][..]), Some(&[FORMAT + 1][..]), Some(&[][..])] {
            let dir = tempfile::tempdir().unwrap();
            let db = open_db(dir.path()).unwrap();
            let tx = db.begin_write().unwrap();
            {
                let mut m = tx.open_table(META).unwrap();
                match bad {
                    Some(v) => drop(m.insert("format", v).unwrap()),
                    None => drop(m.remove("format").unwrap()),
                }
            }
            tx.commit().unwrap();
            drop(db);
            assert!(open_db(dir.path()).is_err(), "bad format {bad:?} accepted");
        }
        // format 3 is a store marked `rejoin`, and only that: a node of format 2 refuses it
        // (it would start it as a voter) and reads every other, so a node that has rejoined
        // can be rolled back
        let dir = tempfile::tempdir().unwrap();
        let format = |db: &redb::Database| {
            let tx = db.begin_read().unwrap();
            let meta = tx.open_table(META).unwrap();
            meta.get("format").unwrap().unwrap().value().to_vec()
        };
        let db = open_db(dir.path()).unwrap();
        assert_eq!(format(&db), [2], "a new store");
        set_rejoining(&db, true).unwrap();
        assert_eq!(format(&db), [3], "a store marked rejoin");
        drop(db);
        let db = open_db(dir.path()).expect("format 3 refused");
        assert!(rejoining(&db).unwrap());
        set_rejoining(&db, false).unwrap();
        assert_eq!(format(&db), [2], "a store no longer marked");
        drop(db);
        let db = open_db(dir.path()).expect("format 2 refused");
        assert_eq!((format(&db), rejoining(&db).unwrap()), (vec![2], false));
    }

    fn log_id(term: u64, node: u64, index: u64) -> LogIdOf<Types> {
        openraft::testing::log_id::<Types>(term, node, index)
    }

    fn entry(index: u64) -> EntryOf<Types> {
        EntryOf::<Types>::new_normal(
            log_id(1, 1, index),
            Command::CreateTenant {
                id: format!("t{index}"),
            },
        )
    }

    /// Why: "ack means durable". What a node told the library is on disk (its vote, an entry,
    /// a truncation, a purge) is what a node that stops right then starts from: there is no
    /// step between the answer and the disk for a crash to fall into. Corrupt records stop
    /// the node loudly.
    #[tokio::test]
    async fn what_the_log_answered_for_is_there_after_a_stop() {
        let dir = tempfile::tempdir().unwrap();
        let vote = openraft::Vote::new(3, 2);
        {
            let db = open_db(dir.path()).unwrap();
            let mut log = Log::open(db.clone()).unwrap();
            log.save_vote(&vote).await.unwrap();
            let (flushed, on_disk) = <Types as openraft::type_config::TypeConfigExt>::oneshot();
            log.append((1..=6).map(entry), IOFlushed::signal(flushed))
                .await
                .unwrap();
            on_disk.await.unwrap().unwrap();
            log.truncate_after(Some(log_id(1, 1, 5))).await.unwrap();
            log.purge(log_id(1, 1, 2)).await.unwrap();
            // an uncommitted write transaction rolls back cleanly on drop
            let tx = db.begin_write().unwrap();
            tx.open_table(ENTRIES)
                .unwrap()
                .insert(99u64, b"{uncommitted".as_slice())
                .unwrap();
            drop(tx);
            // (no shutdown, no flush: the log is dropped as it is)
        }
        {
            let db = open_db(dir.path()).unwrap();
            let mut log = Log::open(db).unwrap();
            assert_eq!(log.read_vote().await.unwrap(), Some(vote));
            let state = log.get_log_state().await.unwrap();
            assert_eq!(state.last_purged_log_id, Some(log_id(1, 1, 2)));
            assert_eq!(state.last_log_id, Some(log_id(1, 1, 5)));
            let held = log.try_get_log_entries(0..100).await.unwrap();
            assert_eq!(held, (3..=5).map(entry).collect::<Vec<_>>());
            log.append([entry(6)], IOFlushed::noop()).await.unwrap();
        }
        {
            let db = open_db(dir.path()).unwrap();
            let held = Log::open(db)
                .unwrap()
                .try_get_log_entries(6..)
                .await
                .unwrap();
            assert_eq!(held, [entry(6)]);
        }
        // a corrupted state.redb file fails closed loudly
        {
            let path = dir.path().join("state.redb");
            let mut raw = std::fs::read(&path).unwrap();
            raw.extend_from_slice(&[0; 700]);
            std::fs::write(&path, &raw).unwrap();
            assert!(
                open_db(dir.path()).is_err(),
                "corrupted state.redb accepted"
            );
        }
        // corrupt vote, purged, or entry JSON is refused loudly on open
        for key in ["vote", "purged"] {
            let d = tempfile::tempdir().unwrap();
            let db = open_db(d.path()).unwrap();
            let tx = db.begin_write().unwrap();
            tx.open_table(META)
                .unwrap()
                .insert(key, b"{bad".as_slice())
                .unwrap();
            tx.commit().unwrap();
            assert!(Log::open(db).is_err(), "corrupt {key} accepted");
        }
        {
            let d = tempfile::tempdir().unwrap();
            let db = open_db(d.path()).unwrap();
            let tx = db.begin_write().unwrap();
            tx.open_table(ENTRIES)
                .unwrap()
                .insert(1u64, b"{bad".as_slice())
                .unwrap();
            tx.commit().unwrap();
            assert!(Log::open(db).is_err(), "corrupt entry accepted");
        }
        // a log purged to its end says so (the next entry follows the purge)
        let empty = tempfile::tempdir().unwrap();
        {
            let db = open_db(empty.path()).unwrap();
            let mut log = Log::open(db).unwrap();
            log.append([entry(1)], IOFlushed::noop()).await.unwrap();
            log.purge(log_id(1, 1, 1)).await.unwrap();
        }
        let state = Log::open(open_db(empty.path()).unwrap())
            .unwrap()
            .get_log_state()
            .await
            .unwrap();
        assert_eq!(
            (state.last_log_id, state.last_purged_log_id),
            (Some(log_id(1, 1, 1)), Some(log_id(1, 1, 1)))
        );
    }

    /// Why: a restart starts from the snapshot, since the log before it is gone. The one a
    /// node kept is the one it starts from; corrupt or incomplete snapshot data stops the node
    /// rather than start it from an empty state under a log that begins in the middle.
    #[tokio::test]
    async fn a_snapshot_is_kept_whole_and_one_that_is_not_one_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = State::default();
        state.apply(&probe::command("acme")).unwrap();
        let meta = SnapshotMetaOf::<Types> {
            last_log_id: Some(log_id(2, 1, 9)),
            last_membership: Default::default(),
        };
        {
            let db = open_db(dir.path()).unwrap();
            let mut machine = Machine::open(db).unwrap();
            assert!(machine.get_current_snapshot().await.unwrap().is_none());
            assert!(
                machine
                    .install_snapshot(&meta, b"junk".to_vec())
                    .await
                    .is_err()
            );
            machine
                .install_snapshot(&meta, state.encode())
                .await
                .unwrap();
        }
        {
            let db = open_db(dir.path()).unwrap();
            let mut again = Machine::open(db).unwrap();
            assert_eq!(
                again.applied_state().await.unwrap().0,
                Some(log_id(2, 1, 9))
            );
            assert_eq!(*again.applied.lock().state, state);
            assert_eq!(
                again
                    .get_current_snapshot()
                    .await
                    .unwrap()
                    .unwrap()
                    .snapshot,
                state.encode()
            );
            let built = again.build_snapshot().await.unwrap();
            assert_eq!((built.meta, built.snapshot), (meta.clone(), state.encode()));
        }
        // incomplete or corrupt snapshot entries in meta are refused loudly
        let meta_bytes = serde_json::to_vec(&meta).unwrap();
        let cases = [
            (Some(&b"{}"[..]), None),
            (None, Some(&b"junk"[..])),
            (Some(meta_bytes.as_slice()), Some(&b"junk"[..])),
        ];
        for (m, s) in cases {
            let d = tempfile::tempdir().unwrap();
            let db = open_db(d.path()).unwrap();
            let tx = db.begin_write().unwrap();
            {
                let mut tbl = tx.open_table(META).unwrap();
                if let Some(m) = m {
                    tbl.insert("snapshot_meta", m).unwrap();
                }
                if let Some(s) = s {
                    tbl.insert("snapshot_state", s).unwrap();
                }
            }
            tx.commit().unwrap();
            assert!(Machine::open(db).is_err(), "{m:?} {s:?}");
        }
    }

    /// Why: a node keeps the snapshot it built and the one it installed from its leader, one
    /// at a time, and never an older one over a newer: a restart starts from the one kept, and
    /// the log before the newer one is purged. A built snapshot that came while an installed
    /// one was committing checked what was kept before that commit was done, and went over it.
    /// (The disk: a lock every commit waits for, held until both snapshots wait on it.)
    #[test]
    fn a_snapshot_older_than_one_being_kept_is_never_kept_over_it() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let dir = tempfile::tempdir().unwrap();
            let disk = Arc::new(std::sync::Mutex::new(()));
            let mut machine = Machine::open(open_db(dir.path()).unwrap()).unwrap();
            machine.hold = Some(disk.clone());
            let machine = Arc::new(machine);
            let meta = |index| SnapshotMetaOf::<Types> {
                last_log_id: Some(log_id(1, 1, index)),
                last_membership: Default::default(),
            };
            let (release, released) = std::sync::mpsc::channel::<()>();
            let (held, holding) = std::sync::mpsc::channel();
            let stalled = std::thread::spawn(move || {
                let _g = disk.lock().unwrap();
                held.send(()).unwrap();
                let _ = released.recv();
            });
            holding.recv().unwrap();
            let keep = |index| {
                let m = machine.clone();
                tokio::spawn(async move { m.keep(meta(index), State::default().encode()).await })
            };
            let (newer, older) = (keep(20), keep(10));
            tokio::time::sleep(Duration::from_millis(100)).await;
            drop(release);
            stalled.join().unwrap();
            newer.await.unwrap().unwrap();
            older.await.unwrap().unwrap();
            let kept = |m: &Machine| m.applied.lock().snapshot.as_ref().unwrap().0.last_log_id;
            assert_eq!(kept(&machine), Some(log_id(1, 1, 20)), "the one given out");
            let again = Machine::open(machine.db.clone()).unwrap();
            assert_eq!(kept(&again), Some(log_id(1, 1, 20)), "the one on disk");
        });
    }
}

/// The whole of it, on clusters in one process: nodes joined by a `Wire` the test cuts and
/// slows, stopped and started from their directories, under tokio's paused clock (timeouts
/// and elections take no real time; the disk is real).
#[cfg(test)]
mod model {
    use super::*;
    use crate::control::KeyLease;
    use crate::control::test_edition::Tenanted;
    type Machine = super::Machine<Tenanted>;
    type Consensus = ConsensusOf<Tenanted>;
    type Plane = PlaneOf<Tenanted>;
    type State = StateOf<Tenanted>;
    use crate::control::{Class, LEASE_MS, NoTenants, Presented};
    use crate::store::now_ms;
    use proptest::prelude::*;
    use std::collections::{HashMap, HashSet};
    use std::sync::atomic::{AtomicU64, Ordering};

    #[derive(Default)]
    struct Net {
        nodes: Mutex<HashMap<u64, Arc<Consensus>>>,
        cut: Mutex<HashSet<(u64, u64)>>,
        delay_ms: AtomicU64,
        /// (a node, ms): the answers to what that node asks arrive this much later.
        late: Mutex<(u64, u64)>,
        /// (a node, an instant): what that node asks before then arrives then (and is
        /// answered then).
        slow: Mutex<Option<(u64, tokio::time::Instant)>>,
        /// (a node, ms): what is sent to that node arrives this much later (and what it asks
        /// does not).
        behind: Mutex<(u64, u64)>,
        /// The peers' own timeout (`Wire::send`'s `within` None), 0 none: the nodes'
        /// `rpc_timeout_ms`.
        peer_timeout_ms: AtomicU64,
    }

    impl Net {
        /// The node `to`, if it runs and the pair is not cut.
        fn reach(&self, from: u64, to: u64) -> anyhow::Result<Arc<Consensus>> {
            if self.cut.lock().contains(&(from.min(to), from.max(to))) {
                bail!("{from} and {to} are cut off");
            }
            self.nodes.lock().get(&to).cloned().context("stopped")
        }
    }

    struct Link(u64, Arc<Net>);

    impl Wire for Link {
        fn send(
            &self,
            to: u64,
            msg: Bytes,
            within: Option<Duration>,
        ) -> BoxFuture<'static, anyhow::Result<Bytes>> {
            let (from, net) = (self.0, self.1.clone());
            let peer = Duration::from_millis(net.peer_timeout_ms.load(Ordering::Relaxed));
            let within = within.or((!peer.is_zero()).then_some(peer));
            let sent = Box::pin(async move {
                // (as the nodes' connections: a message is a frame, or is not sent)
                let most = crate::proto::MAX_FRAME_BYTES - 64;
                anyhow::ensure!(msg.len() <= most, "{} bytes do not fit a frame", msg.len());
                tokio::time::sleep(Duration::from_millis(net.delay_ms.load(Ordering::Relaxed)))
                    .await;
                let slow = *net.slow.lock();
                if let Some((_, until)) = slow.filter(|s| s.0 == from) {
                    tokio::time::sleep_until(until).await;
                }
                let (node, ms) = *net.behind.lock();
                if node == to {
                    tokio::time::sleep(Duration::from_millis(ms)).await;
                }
                let answer = net.reach(from, to)?.receive(from, msg).await?;
                let (asker, ms) = *net.late.lock();
                if asker == from {
                    tokio::time::sleep(Duration::from_millis(ms)).await;
                }
                net.reach(to, from)?;
                Ok(answer)
            });
            match within {
                None => sent,
                Some(t) => Box::pin(async move { tokio::time::timeout(t, sent).await? }),
            }
        }
    }

    struct Cluster {
        /// A node's commits to `state.redb` wait for its lock (`Config::hold_commit`), set
        /// before the node is opened: a disk that stalls.
        holds: Mutex<HashMap<u64, Arc<std::sync::Mutex<()>>>>,
        n: u64,
        /// The voters of the first start (`Config::voters`): every node unless `start_with`.
        voters: Vec<u64>,
        /// The operator's list's nodes (`Config::listed`), as every node goes by them.
        listed: Arc<Mutex<Option<Vec<u64>>>>,
        net: Arc<Net>,
        dir: tempfile::TempDir,
        planes: Vec<Arc<Plane>>,
    }

    /// Why: a panic in the library's core left a node half alive: it answered reads, and its
    /// control plane none (failed first: the process outlived the panic). It aborts the
    /// process, which its supervisor restarts. (The case runs again as a child: the abort
    /// is the process's.)
    #[test]
    fn a_panic_in_the_core_aborts_the_process() {
        use std::os::unix::process::ExitStatusExt;
        if std::env::var_os("LEADER0_CORE_PANIC_CHILD").is_some() {
            let rt = tokio::runtime::Runtime::new().unwrap();
            rt.block_on(async {
                let c = Cluster::start(1).await;
                let node = c.node(1).unwrap();
                node.raft
                    .external_request(|_| panic!("a test's fault in the core"))
                    .await
                    .unwrap();
                tokio::time::sleep(Duration::from_secs(10)).await;
            });
            std::process::exit(0);
        }
        let test = "consensus::model::a_panic_in_the_core_aborts_the_process";
        let out = std::process::Command::new(std::env::current_exe().unwrap())
            .args([test, "--exact", "--nocapture", "--test-threads=1"])
            .env("LEADER0_CORE_PANIC_CHILD", "1")
            .env("RUST_BACKTRACE", "0")
            .output()
            .unwrap();
        let err = String::from_utf8_lossy(&out.stderr);
        assert_eq!(
            out.status.signal(),
            Some(libc::SIGABRT),
            "{:?} {err}",
            out.status
        );
        assert!(err.contains("the control plane's core panicked"), "{err}");
    }

    impl Cluster {
        async fn start(n: u64) -> Cluster {
            Cluster::start_with(n, (1..=n).collect()).await
        }

        /// A cluster of `n` nodes whose first start names `voters`; the leader adds the others
        /// as learners (`learners`).
        async fn start_with(n: u64, voters: Vec<u64>) -> Cluster {
            let planes = (0..n).map(|_| Arc::new(Plane::default())).collect();
            let cluster = Cluster {
                holds: Default::default(),
                n,
                voters,
                listed: Arc::new(Mutex::new(Some(vec![]))),
                net: Arc::default(),
                dir: tempfile::tempdir().unwrap(),
                planes,
            };
            for id in 1..=n {
                cluster.open(id).await;
            }
            // (a first start forms once every node has said it is one)
            cluster.settled().await;
            cluster
        }

        /// Until no running node is gated.
        async fn settled(&self) {
            for _ in 0..600 {
                let nodes: Vec<_> = self.net.nodes.lock().values().cloned().collect();
                if nodes.iter().all(|n| !n.rejoining()) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            panic!("a node of a mended cluster is still gated");
        }

        async fn open(&self, id: u64) {
            let cfg = Config {
                id,
                dir: self.dir.path().join(id.to_string()),
                voters: self.voters.clone(),
                nodes: (1..=self.n).collect(),
                listed: {
                    let listed = self.listed.clone();
                    Arc::new(move || listed.lock().clone())
                },
                hold_commit: self.holds.lock().get(&id).cloned(),
                ..Default::default()
            };
            let wire = Arc::new(Link(id, self.net.clone()));
            let node = Consensus::open(cfg, wire, self.planes[id as usize - 1].clone())
                .await
                .unwrap();
            self.net.nodes.lock().insert(id, node);
        }

        async fn stop(&self, id: u64) {
            let node = self.net.nodes.lock().remove(&id);
            if let Some(node) = node {
                node.shutdown().await;
            }
        }

        /// The leader's `reconcile` of the list of every node, as a node calls it after each
        /// confirmation, until every running node's log has every other node a voter or a
        /// learner.
        async fn learners(&self) {
            let all: BTreeSet<u64> = (1..=self.n).collect();
            self.reconcile(&all).await;
        }

        async fn reconcile(&self, list: &BTreeSet<u64>) {
            for _ in 0..200 {
                let nodes: Vec<_> = self.net.nodes.lock().values().cloned().collect();
                for n in &nodes {
                    let _ = n.reconcile(list, true).await;
                }
                let has = |m: &Members| {
                    let mut known: BTreeSet<u64> = m.learners.iter().copied().collect();
                    known.extend(m.voters.iter().copied());
                    let voters: BTreeSet<u64> = m.voters.iter().copied().collect();
                    known == (list | &voters)
                };
                if nodes.iter().all(|n| has(&n.members())) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            panic!("the learners of {list:?} are not on every node");
        }

        fn node(&self, id: u64) -> Option<Arc<Consensus>> {
            self.net.nodes.lock().get(&id).cloned()
        }

        /// Node `id`'s directory replaced by an empty one, and the node started on it.
        async fn wipe(&self, id: u64) {
            self.stop(id).await;
            std::fs::remove_dir_all(self.dir.path().join(id.to_string())).unwrap();
            self.open(id).await;
        }

        fn cut(&self, a: u64, b: u64) {
            self.net.cut.lock().insert((a.min(b), a.max(b)));
        }

        /// Every pair joined, every node running.
        async fn mend(&self) {
            self.net.cut.lock().clear();
            self.net.delay_ms.store(0, Ordering::Relaxed);
            for id in 1..=self.n {
                if self.node(id).is_none() {
                    self.open(id).await;
                }
            }
        }

        /// Proposes through `via` until some leader answers.
        async fn commit(&self, via: u64, c: &Command) -> Result<(), String> {
            for _ in 0..20 {
                if let Ok(answer) = self.node(via).unwrap().propose(c.clone()).await {
                    return answer;
                }
                // (the leader it knew may be stopped: an election takes a lease and more)
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            panic!("no leader in a mended cluster took {c:?}");
        }

        /// The state node `id` answers from, once it has confirmed it.
        async fn confirmed(&self, id: u64) -> Arc<State> {
            for _ in 0..20 {
                if self.node(id).unwrap().confirm().await.is_ok() {
                    return self.planes[id as usize - 1].state();
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            panic!("node {id} of a mended cluster could not confirm its copy");
        }
    }

    /// The history tests' case count: 24, or the nightly run's `PROPTEST_CASES` up to 400.
    fn history_cases() -> u32 {
        let asked = std::env::var("PROPTEST_CASES")
            .ok()
            .and_then(|v| v.parse().ok());
        asked.map_or(24, |n: u32| n.min(400))
    }

    /// `id` stands for election now, and again until `won`: a test whose steps run within one
    /// proposal's `PATIENCE` does not wait on an election timer's random end (seconds of the
    /// test's clock with split votes, which a loaded disk then pushed past it: CI's
    /// "deadline has elapsed").
    async fn elect(c: &Cluster, id: u64, won: impl Fn() -> bool) {
        for _ in 0..200 {
            if won() {
                return;
            }
            let _ = c.node(id).unwrap().raft.trigger().elect(false).await;
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("{id} not elected");
    }

    fn paused(test: impl Future<Output = ()>) {
        let mut runtime = tokio::runtime::Builder::new_current_thread();
        runtime
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap()
            .block_on(test)
    }

    /// Why: a commit to the control plane's log fsyncs `state.redb`, and it ran on a worker of
    /// the runtime the node answers requests on. Under a loaded disk a commit takes seconds:
    /// CI saw a gateway's appends to one node with a control plane (two workers) go
    /// unanswered for 30 s, and the stacks of loaded runs had the workers in this fsync. A
    /// commit stalled on its disk holds a blocking thread: the runtime goes on meanwhile.
    /// (The disk: a lock every commit waits for, held until the runtime says it went on, or
    /// for 5 s.)
    #[test]
    fn a_commit_stalled_on_its_disk_holds_no_worker() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let c = Cluster::start(1).await;
            c.commit(1, &acme()[0]).await.unwrap(); // (a leader, and its first commits)
            c.stop(1).await;
            let disk = Arc::new(std::sync::Mutex::new(()));
            let cfg = Config {
                id: 1,
                dir: c.dir.path().join("1"),
                voters: vec![1],
                hold_commit: Some(disk.clone()),
                ..Default::default()
            };
            let wire = Arc::new(Link(1, c.net.clone()));
            let node = Consensus::open(cfg, wire, c.planes[0].clone())
                .await
                .unwrap();
            c.net.nodes.lock().insert(1, node.clone());
            let (went_on, ran) = std::sync::mpsc::channel();
            let (held, holding) = std::sync::mpsc::channel();
            let stalled = std::thread::spawn(move || {
                let _g = disk.lock().unwrap();
                held.send(()).unwrap();
                ran.recv_timeout(Duration::from_secs(5)).is_err()
            });
            holding.recv().unwrap();
            let commit = tokio::spawn(async move { node.propose(acme()[1].clone()).await });
            tokio::time::sleep(Duration::from_millis(200)).await;
            let _ = went_on.send(());
            assert!(
                !stalled.join().unwrap(),
                "the runtime stood while a commit waited on its disk"
            );
            commit.await.unwrap().unwrap().unwrap();
        });
    }

    /// Why: a snapshot of the control plane's state is committed to `state.redb` (an fsync),
    /// and it was committed on a worker of the runtime, under the lock every reader of the
    /// state takes (`Consensus::state`: the audit drain, `confirm`, the next apply). Under a
    /// loaded disk a commit takes seconds (CI: 20 s), and the node stood that long. A snapshot
    /// stalled on its disk holds a blocking thread and no reader. (The disk: a lock every
    /// commit waits for, held until the runtime and a reader have gone on, or for 5 s.)
    #[test]
    fn a_snapshot_stalled_on_its_disk_holds_no_worker_and_no_reader() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let c = Cluster::start(1).await;
            c.commit(1, &acme()[0]).await.unwrap(); // (a leader, and its first commits)
            c.stop(1).await;
            let disk = Arc::new(std::sync::Mutex::new(()));
            let cfg = Config {
                id: 1,
                dir: c.dir.path().join("1"),
                voters: vec![1],
                hold_commit: Some(disk.clone()),
                ..Default::default()
            };
            let wire = Arc::new(Link(1, c.net.clone()));
            let node = Consensus::open(cfg, wire, c.planes[0].clone())
                .await
                .unwrap();
            c.net.nodes.lock().insert(1, node.clone());
            node.propose(acme()[1].clone()).await.unwrap().unwrap();
            let (went_on, ran) = std::sync::mpsc::channel();
            let (held, holding) = std::sync::mpsc::channel();
            let stalled = std::thread::spawn(move || {
                let _g = disk.lock().unwrap();
                held.send(()).unwrap();
                ran.recv_timeout(Duration::from_secs(5)).is_err()
            });
            holding.recv().unwrap();
            let n = node.clone();
            let snapshot = tokio::spawn(async move { n.raft.trigger().snapshot().await });
            tokio::time::sleep(Duration::from_millis(200)).await;
            // a reader of the state, on a thread of its own, while the snapshot is held
            let (read, reading) = std::sync::mpsc::channel();
            let n = node.clone();
            std::thread::spawn(move || read.send(probe::count(&n.state())).unwrap());
            let tenants = reading.recv_timeout(Duration::from_secs(2));
            let _ = went_on.send(());
            assert!(
                !stalled.join().unwrap(),
                "the runtime stood while a snapshot waited on its disk"
            );
            assert_eq!(
                tenants,
                Ok(1),
                "a reader of the state waited on the snapshot"
            );
            snapshot.await.unwrap().unwrap();
            // (and a shutdown with no commit under way waits for none)
            let t = crate::clock::now();
            node.shutdown().await;
            let took = crate::clock::elapsed(t);
            assert!(took < Duration::from_secs(2), "{took:?}");
        });
    }

    /// Why: a proposal whose entry was discarded and never committed (it was on a deposed
    /// leader alone) is asked again, and that ask's answer is the command's: done, not an
    /// outcome unknown (`Propose`'s `AnsweredWhenKnown`; `MC_propose_unknown` answered it so).
    #[test]
    fn an_entry_discarded_and_never_committed_is_asked_again_and_done() {
        paused(async {
            let c = Cluster::start(5).await;
            let leads = |id: u64| c.node(id).is_some_and(|n| n.leader() == Some(id));
            let mut leader = None;
            for _ in 0..200 {
                leader = (1..=5).find(|&id| leads(id));
                if leader.is_some() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let old = leader.expect("no leader");
            for id in (1..=5).filter(|&id| id != old) {
                c.cut(old, id);
            }
            // its entry on its own log alone, while the others elect another leader
            let asked = c.node(old).unwrap();
            let create = probe::command("acme");
            let answer = tokio::spawn(async move { asked.propose(create).await });
            let next = (1..=5).find(|&id| id != old).unwrap();
            elect(&c, next, || leads(next)).await;
            // the new leader's log takes the entry's place there: discarded, asked again
            c.mend().await;
            assert_eq!(answer.await.unwrap().ok(), Some(Ok(())));
            let state = c.confirmed(next).await;
            assert!(probe::seen(&state, "acme"));
            for id in 1..=5 {
                c.stop(id).await;
            }
        });
    }

    /// Why: a build without a class setting (the design notes §4.3) applies every command
    /// as a build with it does, so planes never hold different states by build; but it cannot
    /// serve a class that sets it. Once one is committed, its state machine stops, saying so, and
    /// the node forgets its copy of the classes, rather than serve the tenant's streams as a
    /// plain class's (trimmed mid-arena) from the copy it last confirmed.
    #[test]
    fn a_plane_stops_once_a_class_this_build_has_not_is_committed() {
        paused(async {
            let c = Cluster::start(1).await;
            c.commit(1, &probe::command("acme")).await.unwrap();
            // (a copy the node confirmed, which it serves the tenant's streams from)
            assert!(c.confirmed(1).await.class("acme/s").is_some());
            // (the node's storage fence: `LocalNode::fence`)
            let fence = Arc::new(std::sync::atomic::AtomicBool::new(false));
            c.planes[0].fence_with(fence.clone());
            let class = Class {
                retention_ms: Some(60_000),
                extents: true,
                ..Default::default()
            };
            let set = Command::SetClass {
                tenant: "acme".into(),
                class,
            };
            let e = c.node(1).unwrap().propose(set).await.unwrap_err();
            assert!(
                format!("{e:#}").contains("extents is not in this build"),
                "{e:#}"
            );
            let create = probe::command("bolt");
            assert!(c.node(1).unwrap().propose(create).await.is_err(), "stopped");
            // and the node serves no tenant from the copy it held: it has confirmed none
            // (`class_unknown`: a tenant's streams wait), so it keeps no class's retention
            let plane = &c.planes[0];
            assert_eq!((plane.asked(), plane.state().class("acme/s")), (None, None));
            // nor keeps or cuts the tenant's data: its storage is fenced as at a fatal error
            // (no write, replicate or retention pass until it restarts, which `decode` refuses)
            assert!(fence.load(std::sync::atomic::Ordering::Acquire));
            c.stop(1).await;
        });
    }

    /// Nodes of either edition on one net (`mixed_editions`): what `Link` hands a message to.
    trait Receive: Send + Sync {
        fn take(
            self: Arc<Self>,
            from: u64,
            msg: Bytes,
        ) -> BoxFuture<'static, anyhow::Result<Bytes>>;
    }

    impl<T: Tenancy> Receive for ConsensusOf<T> {
        fn take(
            self: Arc<Self>,
            from: u64,
            msg: Bytes,
        ) -> BoxFuture<'static, anyhow::Result<Bytes>> {
            Box::pin(async move { self.receive(from, msg).await })
        }
    }

    #[derive(Default)]
    struct MixedNet(Mutex<HashMap<u64, Arc<dyn Receive>>>);
    struct MixedLink(u64, Arc<MixedNet>);

    impl Wire for MixedLink {
        fn send(
            &self,
            to: u64,
            msg: Bytes,
            _: Option<Duration>,
        ) -> BoxFuture<'static, anyhow::Result<Bytes>> {
            let (from, net) = (self.0, self.1.clone());
            Box::pin(async move {
                let node = net.0.lock().get(&to).cloned().context("stopped")?;
                tokio::time::timeout(PATIENCE, node.take(from, msg)).await?
            })
        }
    }

    /// Why: a Core node (`NoTenants`) cannot serve a tenant's command, and an Enterprise
    /// cluster may hold one beside it (an upgrade to Enterprise, a rollback). Against the
    /// Editions model (crates/models/src/editions.rs), step for step: the Core node applies
    /// the cluster's commands as its peers do; at a tenant's it stops before it applies it
    /// (`halt`: its state stays the log's prefix, so a snapshot of it is one) and fences its
    /// storage (`fence`), while its peers go on; started again it stops again, and started
    /// empty it stops at the snapshot a leader sends, never reading it without the tenant
    /// (`refuse`).
    #[test]
    fn a_core_node_stops_at_a_tenant_s_command_and_its_peers_go_on() {
        paused(async {
            let dir = tempfile::tempdir().unwrap();
            let net = Arc::new(MixedNet::default());
            let cfg = |id: u64| Config {
                id,
                dir: dir.path().join(id.to_string()),
                voters: vec![1, 2, 3],
                ..Default::default()
            };
            let link = |id| Arc::new(MixedLink(id, net.clone()));
            let mut ent = vec![];
            for id in [1, 2] {
                let node = Consensus::open(cfg(id), link(id), Arc::default())
                    .await
                    .unwrap();
                net.0.lock().insert(id, node.clone());
                ent.push(node);
            }
            let open_core = || async {
                let (plane, fence) = (Arc::new(PlaneOf::<NoTenants>::default()), Arc::default());
                plane.fence_with(Arc::clone(&fence));
                let node = ConsensusOf::open(cfg(3), link(3), plane.clone())
                    .await
                    .unwrap();
                net.0.lock().insert(3, node.clone());
                (node, plane, fence)
            };
            let (core, plane, fence) = open_core().await;
            let fenced = |f: &Arc<std::sync::atomic::AtomicBool>| f.load(Ordering::Acquire);
            let commit = |c: Command| {
                let ent = ent.clone();
                async move {
                    for _ in 0..30 {
                        for n in &ent {
                            if let Ok(answer) = n.propose(c.clone()).await {
                                return answer;
                            }
                        }
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                    panic!("no leader took {c:?}");
                }
            };
            let replace = |from| Command::Replace {
                from,
                nodes: vec![crate::proto::Member {
                    id: 1,
                    domain: "d".into(),
                    addr: "tcp://n1:7000".into(),
                    group: None,
                }],
                rules: crate::proto::Rules {
                    zones: false,
                    scheme: 1,
                    target_copies: 3,
                    copies: Default::default(),
                    owned: Default::default(),
                    groups: vec![],
                    keys: Default::default(),
                },
                before: None,
            };
            // (formed: every node has confirmed its copy)
            for n in [&ent[0], &ent[1]] {
                while n.confirm().await.is_err() {}
            }
            while core.confirm().await.is_err() {}
            // the cluster's own command: every edition applies it alike
            commit(replace(0)).await.unwrap();
            // (each has applied what was committed when it asks: `confirm`)
            while core.confirm().await.is_err() {}
            while ent[0].confirm().await.is_err() {}
            assert_eq!(core.state().list(), ent[0].state().list());
            assert_eq!(core.state().encode(), ent[0].state().encode());
            assert!(!fenced(&fence));
            // a tenant's: the Core node stops before it, its peers go on (its answer may be
            // lost, and the command sent again refused as done, if the Core node led)
            let created = commit(probe::command("acme")).await;
            assert!(created.is_ok() || created == Err("the tenant exists".into()));
            for _ in 0..50 {
                if fenced(&fence) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            assert!(fenced(&fence), "the Core node fenced its storage");
            assert_eq!(plane.asked(), None, "and forgot its copy");
            let prefix = core.state();
            assert_eq!(prefix.list().map(|l| l.version), Some(1));
            assert_eq!(
                StateOf::<NoTenants>::decode(&prefix.encode()).as_ref(),
                Some(&*prefix)
            );
            assert!(core.propose(replace(1)).await.is_err(), "its part stopped");
            commit(probe::command("bolt")).await.unwrap();
            while ent[0].confirm().await.is_err() {}
            assert_eq!(ent[0].state().tenants().len(), 2);
            core.shutdown().await;
            net.0.lock().remove(&3);
            // started again on its directory: it replays the entry and stops again
            let (core, _, fence) = open_core().await;
            for _ in 0..50 {
                if fenced(&fence) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            assert!(fenced(&fence), "stopped again");
            core.shutdown().await;
            net.0.lock().remove(&3);
            // started empty, past a snapshot of the tenants: it stops at the snapshot
            for from in 1..=SNAPSHOT_EVERY * 2 {
                commit(replace(from)).await.unwrap();
            }
            // (the leaders' logs begin past the tenant's entry: what the node is sent is a
            // snapshot that holds it)
            for n in &ent {
                let snapshot = n.applied.lock().snapshot.as_ref().map(|s| s.0.last_log_id);
                assert!(
                    snapshot.flatten().is_some_and(|l| l.index > SNAPSHOT_EVERY),
                    "{snapshot:?}"
                );
            }
            std::fs::remove_dir_all(dir.path().join("3")).unwrap();
            let (core, plane, fence) = open_core().await;
            for _ in 0..100 {
                if fenced(&fence) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            assert!(fenced(&fence), "stopped at the snapshot");
            assert_eq!(plane.asked(), None);
            assert!(
                core.state()
                    .list()
                    .is_none_or(|l| l.version < 2 * SNAPSHOT_EVERY)
            );
            core.shutdown().await;
            for n in ent {
                n.shutdown().await;
            }
        });
    }

    /// Why: a node whose directory was emptied takes a first start only if every other node
    /// answers its probe that it never heard from a leader (`told`, WipedVoter). A node
    /// answered from the library's metrics, which read as an empty node's until its core has
    /// read the store: opened again while the wiped node probed, it said it held nothing, and
    /// the wiped node took a first start, voted, and elected the node that lacked an entry the
    /// two others held (the history test's revocation, answered and then lost). A node answers
    /// with what its directory holds from the moment it is open.
    #[test]
    fn a_node_answers_a_probe_with_what_its_directory_holds_from_the_moment_it_is_open() {
        paused(async {
            let c = Cluster::start(3).await;
            c.commit(1, &acme()[0]).await.unwrap();
            c.confirmed(2).await;
            c.stop(2).await;
            c.open(2).await;
            let probed = c.node(1).unwrap().call::<Probed>(2, &Msg::Probe).await;
            let (vote, last, ..) = probed.expect("no answer");
            let heard = vote.is_committed() || last.is_some_and(|i| i > 0);
            assert!(
                heard,
                "node 2 says it never heard from a leader: {vote}, {last:?}"
            );
            for id in 1..=3 {
                c.stop(id).await;
            }
        });
    }

    /// Why: a directory is taken for a lost one (gated, rejoining as WipedVoter's wiped node)
    /// only if it holds nothing: no vote, no entry, no purge, no snapshot. A node that voted
    /// and was stopped before any entry reached it holds a promise, and lost nothing: it is
    /// not gated. (The gate's mutant `vote || (entries && purge)` took it for lost.)
    #[test]
    fn a_directory_that_holds_only_a_vote_is_not_taken_for_a_lost_one() {
        paused(async {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("1");
            {
                let mut log = Log::open(open_db(&path).unwrap()).unwrap();
                log.save_vote(&openraft::Vote::new(3, 2)).await.unwrap();
            }
            let cfg = Config {
                id: 1,
                dir: path,
                voters: vec![1, 2, 3],
                ..Default::default()
            };
            let wire = Arc::new(Link(1, Arc::new(Net::default())));
            let node = Consensus::open(cfg, wire, Arc::new(Plane::default()))
                .await
                .unwrap();
            assert_eq!(*node.gate.lock(), Gate::Open);
            node.shutdown().await;
        });
    }

    /// Why: only a discarded entry is asked again (`propose`). A proposal that no majority
    /// takes is an outcome unknown after `PATIENCE`, as its caller is told it is: asked again,
    /// it would hold its caller twice that, past the nodes' patience for a forwarded command.
    #[test]
    fn a_proposal_no_majority_takes_is_unknown_after_patience_and_no_more() {
        paused(async {
            let c = Cluster::start(3).await;
            let leads = |id: u64| c.node(id).is_some_and(|n| n.leader() == Some(id));
            let mut leader = None;
            for _ in 0..200 {
                leader = (1..=3).find(|&id| leads(id));
                if leader.is_some() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let leader = leader.expect("no leader");
            for id in (1..=3).filter(|&id| id != leader) {
                c.stop(id).await;
            }
            let t = crate::clock::tokio_now();
            let create = probe::command("acme");
            let answer = c.node(leader).unwrap().propose(create).await;
            assert!(answer.is_err(), "{answer:?}");
            let took = crate::clock::tokio_now() - t;
            assert!(took >= PATIENCE && took < 2 * PATIENCE, "{took:?}");
            c.stop(leader).await;
        });
    }

    /// Why: a proposal whose entry the library discards (`LogEntryDiscarded`: another leader's
    /// log took its place here) may be committed yet, through a node that holds it. Read as
    /// "not the leader, nothing done", it was proposed again, and the node answered the second
    /// time's refusal, "the tenant exists", for a create its own first time did. It is asked
    /// again still, but its refusal is an outcome unknown, and said so (spec/README.md,
    /// Propose: `MC_propose_reask`).
    #[test]
    fn an_entry_discarded_and_committed_elsewhere_is_no_refusal() {
        paused(async {
            let c = Cluster::start(5).await;
            let leads = |id: u64| c.node(id).is_some_and(|n| n.leader() == Some(id));
            let link = |a: u64, b: u64| c.net.cut.lock().remove(&(a.min(b), a.max(b)));
            let until = async |what: &str, ok: &dyn Fn() -> bool| {
                for _ in 0..10_000 {
                    if ok() {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                panic!("{what}");
            };
            until("a leader", &|| (1..=5).any(leads)).await;
            let l = (1..=5).find(|&id| leads(id)).unwrap();
            let f: Vec<u64> = (1..=5).filter(|&id| id != l).collect();
            for a in 1..=5 {
                for b in a + 1..=5 {
                    c.cut(a, b);
                }
            }
            // the leader's entry reaches f[0] alone: on two nodes of five, not committed
            link(l, f[0]);
            let asked = c.node(l).unwrap();
            let create = probe::command("acme");
            let answer = tokio::spawn(async move { asked.propose(create).await });
            tokio::time::sleep(Duration::from_millis(50)).await;
            c.cut(l, f[0]);
            // one of the three others is elected (`w`) and cut off from the two that voted for
            // it before its entry at that index reaches them (the messages are slow): it is on
            // `w` alone
            let three = [f[1], f[2], f[3]];
            c.net.delay_ms.store(30, Ordering::Relaxed);
            let pairs = [(f[1], f[2]), (f[1], f[3]), (f[2], f[3])];
            for (a, b) in pairs {
                link(a, b);
            }
            elect(&c, f[1], || three.iter().any(|&id| leads(id))).await;
            let w = three.into_iter().find(|&id| leads(id)).unwrap();
            let v: Vec<u64> = three.into_iter().filter(|&id| id != w).collect();
            for (a, b) in pairs {
                c.cut(a, b);
            }
            // (and stopped, so that they stand in no election until f[0]'s below)
            for &id in &v {
                c.stop(id).await;
            }
            c.net.delay_ms.store(0, Ordering::Relaxed);
            // past its lease, `w` takes no proposal; its entry replaces the old leader's, which
            // is discarded there, and the old leader asks `w`: refused, before an append
            tokio::time::sleep(Duration::from_millis(600)).await;
            link(w, l);
            tokio::time::sleep(Duration::from_millis(200)).await;
            // f[0], which holds the entry, is elected by the two (none else can be: their logs
            // are behind its) and commits it; the old leader, which asked `w` until then, asks
            // f[0]
            for b in [v[0], v[1], l] {
                link(f[0], b);
            }
            for &id in &v {
                c.open(id).await;
            }
            elect(&c, f[0], || leads(f[0])).await;
            let answer = answer.await.unwrap();
            // (before: Ok(Err("the tenant exists")))
            let unknown = answer.as_ref().err().map(|e| format!("{e:#}"));
            let mine = |e: String| e.contains("discarded") && e.contains("the tenant exists");
            assert!(unknown.is_some_and(mine), "{answer:?}");
            c.mend().await;
            let state = c.confirmed(f[0]).await;
            assert!(probe::seen(&state, "acme"));
            for id in 1..=5 {
                c.stop(id).await;
            }
        });
    }

    /// Why: the control plane's directory took no lock. A node dropped and opened again in one
    /// process while its old control plane was still stopping (it notices a quarter of a lease
    /// later), or two processes given one data directory, ran two raft instances on one log
    /// (the restart test's "no leader" on a busy runner, job 139572333217). A second open waits
    /// for the first to shut down, and refuses if it does not.
    #[test]
    fn a_second_control_plane_on_a_directory_waits_for_the_first_to_stop_or_is_refused() {
        paused(async {
            let c = Cluster::start(1).await;
            let again = |c: &Cluster| {
                let cfg = Config {
                    id: 1,
                    dir: c.dir.path().join("1"),
                    voters: vec![1],
                    ..Default::default()
                };
                let wire = Arc::new(Link(1, c.net.clone()));
                Consensus::open(cfg, wire, Arc::new(Plane::default()))
            };
            let t = crate::clock::tokio_now();
            let e = again(&c).await.err().expect("refused while the first runs");
            assert!(
                format!("{e:#}").contains("another control plane holds it"),
                "{e:#}"
            );
            // (the clock is paused: it waited exactly its time, and no step past it)
            let waited = crate::clock::tokio_now() - t;
            assert_eq!(waited, 2 * PATIENCE, "the wait before a refusal");
            // the first stops a while after the second asks: the second waits, then opens
            let first = c.node(1).unwrap();
            let stop = tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(3)).await;
                first.shutdown().await;
            });
            let second = again(&c).await.expect("opened once the first stopped");
            stop.await.unwrap();
            second.shutdown().await;
        });
    }

    #[derive(Clone, Debug)]
    enum Op {
        Propose(u64, Command),
        Cut(u64, u64),
        Mend,
        Stop(u64),
        Start(u64),
        Slow(u64),
        /// The node's directory replaced by an empty one (one node at a time: WipedVoter's).
        Wipe(u64),
    }

    fn command() -> impl Strategy<Value = Command> {
        let tenant = || (0..3usize).prop_map(|i| ["acme", "bolt", "c-3"][i].to_string());
        let key = || (0..2usize).prop_map(|i| ["k1", "k2"][i].to_string());
        prop_oneof![
            3 => tenant().prop_map(|id| Command::CreateTenant { id }),
            1 => tenant().prop_map(|id| Command::DeleteTenant { id }),
            4 => (tenant(), key(), any::<u8>(), any::<bool>()).prop_map(|(tenant, key, d, read)| {
                Command::IssueKey { tenant, key, digest: [d; 32], read, write: !read, expires_ms: None }
            }),
            2 => (tenant(), key()).prop_map(|(tenant, key)| Command::RevokeKey { tenant, key }),
            1 => (tenant(), prop::option::of(1u64..9)).prop_map(|(tenant, retention_ms)| {
                Command::SetClass { tenant, class: Class { retention_ms, ..Default::default() } }
            }),
        ]
    }

    fn ops() -> impl Strategy<Value = Vec<Op>> {
        let node = || 1u64..=5;
        prop::collection::vec(
            prop_oneof![
                12 => (node(), command()).prop_map(|(via, c)| Op::Propose(via, c)),
                2 => (node(), node()).prop_map(|(a, b)| Op::Cut(a, b)),
                1 => Just(Op::Mend),
                1 => node().prop_map(Op::Stop),
                1 => node().prop_map(Op::Start),
                1 => (0u64..60).prop_map(Op::Slow),
                1 => node().prop_map(Op::Wipe),
            ],
            1..60,
        )
    }

    /// One history on `n` nodes. Commands are proposed one at a time, so the order they are
    /// answered in is the order they are committed in, and `reference` is the state that
    /// order gives. A proposal with no answer may be committed or not: the cluster is mended
    /// and the command proposed again until it is answered, after which it has been applied
    /// once either way (a second application of any command here is refused or changes
    /// nothing, and a proposal that got no answer is not on its way any more).
    async fn history(n: u64, ops: Vec<Op>) {
        let cluster = Cluster::start(n).await;
        let mut reference = State::default();
        let id = |seed: u64| (seed - 1) % n + 1;
        for op in ops {
            match op {
                Op::Propose(via, c) => {
                    let via = (0..n)
                        .map(|i| id(via + i))
                        .find(|&i| cluster.node(i).is_some());
                    let answer = match via {
                        Some(via) => cluster.node(via).unwrap().propose(c.clone()).await.ok(),
                        None => None,
                    };
                    match answer {
                        Some(answer) => {
                            assert_eq!(answer, reference.apply(&c).map_err(String::from), "{c:?}")
                        }
                        None => {
                            cluster.mend().await;
                            let _ = cluster.commit(1, &c).await;
                            let _ = reference.apply(&c);
                        }
                    }
                }
                Op::Cut(a, b) => cluster.cut(id(a), id(b)),
                Op::Mend => cluster.mend().await,
                Op::Stop(i) => cluster.stop(id(i)).await,
                Op::Start(i) if cluster.node(id(i)).is_none() => cluster.open(id(i)).await,
                Op::Start(_) => {}
                Op::Slow(ms) => cluster.net.delay_ms.store(ms, Ordering::Relaxed),
                Op::Wipe(i) => {
                    // (once no other node rejoins: two directories lost at once may be all
                    // the copies of an entry)
                    let delay = cluster.net.delay_ms.load(Ordering::Relaxed);
                    let cut = cluster.net.cut.lock().clone();
                    let stopped: Vec<u64> =
                        (1..=n).filter(|&i| cluster.node(i).is_none()).collect();
                    cluster.mend().await;
                    cluster.settled().await;
                    for s in stopped {
                        cluster.stop(s).await;
                    }
                    *cluster.net.cut.lock() = cut;
                    cluster.net.delay_ms.store(delay, Ordering::Relaxed);
                    if cluster.node(id(i)).is_some() {
                        cluster.wipe(id(i)).await;
                    }
                }
            }
        }
        cluster.mend().await;
        cluster.settled().await;
        for id in 1..=n {
            assert_eq!(*cluster.confirmed(id).await, reference, "node {id}");
        }
        for id in 1..=n {
            cluster.stop(id).await;
        }
    }

    proptest! {
        // (each case is a cluster with real fsyncs: 24 on a PR; the nightly run's
        // PROPTEST_CASES, at most 400, the count that once passed by hand)
        #![proptest_config(ProptestConfig { cases: history_cases(), ..ProptestConfig::default() })]

        /// Why: this log is where a key is revoked and a tenant deleted, and every node
        /// answers from its own copy. Whatever is cut, slowed, stopped and started, a command
        /// that was answered must be in every node's state for good, in the one order all of
        /// them applied; one that was refused must have changed nothing anywhere; a node
        /// back from its directory must hold what it held; and a node whose directory was
        /// replaced by an empty one must come back with all of it, as a voter.
        #[test]
        fn three_nodes_agree_with_what_was_answered(ops in ops()) {
            paused(history(3, ops));
        }

        #[test]
        fn five_nodes_agree_with_what_was_answered(ops in ops()) {
            paused(history(5, ops));
        }
    }

    /// Why: WipedVoter's counterexample (MC_wiped_voter) on the code, step by step. The entry
    /// is on the leader and one node only (Append, Replicate, Commit); that node's directory
    /// is replaced by an empty one (Wipe); the leader is out of reach. The two others must
    /// not elect a leader that lacks the entry: the code before the learner rule did, the
    /// wiped node voting for the one that never got it. Then (MC_wiped_learner: Demote,
    /// Check, Promote, Ungate, with the leader stopped in the middle) it comes back as a
    /// voter, and counts: with another node stopped, it and the third commit.
    #[test]
    fn a_wiped_node_helps_elect_no_leader_that_lacks_what_it_answered_for() {
        paused(async {
            let c = Cluster::start(3).await;
            c.commit(1, &acme()[0]).await.unwrap();
            let l = c.node(1).unwrap().leader().unwrap();
            let [w, b] = [1, 2, 3]
                .map(|i| i)
                .into_iter()
                .filter(|&i| i != l)
                .collect::<Vec<_>>()[..]
            else {
                unreachable!()
            };
            let mut both = State::default();
            acme().iter().for_each(|cmd| both.apply(cmd).unwrap());
            // Append, Replicate(w), Commit: on the leader and w, not b
            c.cut(l, b);
            c.commit(l, &acme()[1]).await.unwrap();
            // Wipe(w), and the leader out of reach
            c.wipe(w).await;
            c.cut(l, w);
            // Elect(b, {b, w}) must not happen: whoever answers holds the key
            for _ in 0..20 {
                tokio::time::sleep(Duration::from_secs(1)).await;
                for id in [w, b] {
                    if c.node(id).unwrap().confirm().await.is_ok() {
                        let state = c.planes[id as usize - 1].state();
                        assert_eq!(*state, both, "node {id} answers without the entry");
                    }
                }
            }
            // Demote, then the leader stopped while w is a learner (every message slowed, so
            // that it is one for a while), then Check, Promote and Ungate by whoever leads
            use openraft::async_runtime::watch::WatchReceiver;
            let learner_of = |id: u64| {
                let node = c.node(id)?;
                let m = node.raft.metrics().borrow_watched().clone();
                let members = m.membership_config.membership();
                let learner = members.non_write_voter_ids().any(|v| v == w);
                (learner && m.current_leader == Some(id)).then_some(id)
            };
            c.net.delay_ms.store(40, Ordering::Relaxed);
            c.net.cut.lock().clear();
            let mut demoted_by = None;
            for _ in 0..6000 {
                demoted_by = [l, b].into_iter().find_map(learner_of);
                if demoted_by.is_some() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let demoted_by = demoted_by.expect("no leader made the wiped node a learner");
            assert_ne!(
                *c.node(w).unwrap().gate.lock(),
                Gate::Open,
                "a learner that votes"
            );
            c.stop(demoted_by).await;
            tokio::time::sleep(Duration::from_secs(3)).await;
            c.mend().await;
            c.settled().await;
            for id in [1, 2, 3] {
                let node = c.node(id).unwrap();
                let m = node.raft.metrics().borrow_watched().clone();
                let voters: BTreeSet<u64> = m.membership_config.membership().voter_ids().collect();
                assert_eq!(voters, BTreeSet::from([1, 2, 3]), "node {id}'s voters");
            }
            // it counts, and votes: with the node that led first stopped, it and the third
            // elect a leader and commit
            c.stop(l).await;
            let more = probe::command("bolt");
            c.commit(w, &more).await.unwrap();
            both.apply(&more).unwrap();
            for id in [w, b] {
                assert_eq!(*c.confirmed(id).await, both, "node {id}");
            }
        });
    }

    /// Why: `MC_wiped_known_by_vote` on the code. The entry is on the leader and the wiped
    /// node only; the two others then stand for election (the leader restarted, cut off from
    /// the third), so neither holds a committed vote when the wiped node asks. Taken for a
    /// first start, the wiped node voted for the one that lacked the entry. A log past its
    /// first entry says a leader was heard, whatever the vote says now.
    #[test]
    fn a_wiped_node_takes_no_first_start_from_nodes_that_stood_for_election() {
        paused(async {
            let c = Cluster::start(3).await;
            c.commit(1, &acme()[0]).await.unwrap();
            let l = c.node(1).unwrap().leader().unwrap();
            let [w, b] = [1, 2, 3]
                .into_iter()
                .filter(|&i| i != l)
                .collect::<Vec<_>>()[..]
            else {
                unreachable!()
            };
            let mut both = State::default();
            acme().iter().for_each(|cmd| both.apply(cmd).unwrap());
            // on the leader and w, not b
            c.cut(l, b);
            c.commit(l, &acme()[1]).await.unwrap();
            // w's directory goes; the leader restarts, cut off from b: both stand
            c.stop(w).await;
            std::fs::remove_dir_all(c.dir.path().join(w.to_string())).unwrap();
            c.stop(l).await;
            c.open(l).await;
            tokio::time::sleep(Duration::from_secs(10)).await;
            for id in [l, b] {
                use openraft::async_runtime::watch::WatchReceiver;
                let vote = c.node(id).unwrap().raft.metrics().borrow_watched().vote;
                assert!(!vote.is_committed(), "node {id} did not stand: {vote}");
            }
            c.open(w).await;
            // (once it has the leader's answer, the leader is out of its reach)
            tokio::time::sleep(Duration::from_millis(1)).await;
            c.cut(l, w);
            // whoever answers holds the key
            for _ in 0..20 {
                tokio::time::sleep(Duration::from_secs(1)).await;
                for id in [w, b] {
                    if c.node(id).unwrap().confirm().await.is_ok() {
                        let state = c.planes[id as usize - 1].state();
                        assert_eq!(*state, both, "node {id} answers without the entry");
                    }
                }
            }
            c.mend().await;
            c.settled().await;
            for id in [1, 2, 3] {
                assert_eq!(*c.confirmed(id).await, both, "node {id}");
            }
        });
    }

    /// Why: a rejoin's handler can outlive its leadership (its future dropped at `PATIENCE`,
    /// the change it asked for going on in the library). One that read "a voter" under an
    /// earlier leadership and demotes after another leader promoted the node leaves it a
    /// learner for good, its gauge at 0. A change is made only under the leader it was read
    /// under.
    #[test]
    fn a_rejoin_read_under_an_earlier_leader_changes_no_membership() {
        paused(async {
            use openraft::async_runtime::watch::WatchReceiver;
            use openraft::vote::RaftLeaderId;
            let c = Cluster::start(3).await;
            c.commit(1, &acme()[0]).await.unwrap();
            let l = c.node(1).unwrap().leader().unwrap();
            let vote = c.node(l).unwrap().raft.metrics().borrow_watched().vote;
            let stale = vote.leader_id().to_committed();
            // another leadership: the leader restarted
            c.stop(l).await;
            tokio::time::sleep(Duration::from_secs(3)).await;
            c.open(l).await;
            c.commit(l, &acme()[1]).await.unwrap();
            let n = c.node(l).unwrap().leader().unwrap();
            let v = [1, 2, 3].into_iter().find(|&i| i != n).unwrap();
            let leader = c.node(n).unwrap();
            let membership = || {
                leader
                    .raft
                    .metrics()
                    .borrow_watched()
                    .membership_config
                    .clone()
            };
            let before = membership();
            // (a handler stopped half way leaves the node a learner: none of its steps may be
            // taken, so the membership is the one it was)
            // (answered as by a node that does not lead: the rejoining node asks again)
            let stale_rejoin = leader.rejoin_at(v, true, stale).await;
            assert!(!matches!(stale_rejoin, Ok(Some(_))), "{stale_rejoin:?}");
            tokio::time::sleep(Duration::from_secs(1)).await;
            let after = membership();
            assert_eq!(
                after.log_id(),
                before.log_id(),
                "a stale rejoin changed the membership"
            );
            // a node that does not lead, asked under its own leader, does nothing either
            let f = c.node(v).unwrap();
            let current = f
                .raft
                .metrics()
                .borrow_watched()
                .vote
                .leader_id()
                .to_committed();
            assert_eq!(f.rejoin_at(n, false, current).await.unwrap(), None);
            assert_eq!(f.rejoin_at(n, true, current).await.unwrap(), None);
            assert_eq!(
                membership().log_id(),
                before.log_id(),
                "a follower changed it"
            );
        });
    }

    /// Why: the library's transfer path stands for election whatever `enable_elect` says,
    /// so a node rejoining must refuse a hand-off itself: one that took it would lead with a
    /// log it does not hold (of five with two wiped, `handoff` can name a node the leader
    /// cleared). And a hand-off is taken only from the leader that sends it: any peer could
    /// otherwise depose a live leader at will.
    #[test]
    fn a_hand_off_is_refused_by_a_rejoining_node_and_taken_only_from_its_leader() {
        paused(async {
            use openraft::async_runtime::watch::WatchReceiver;
            let c = Cluster::start(3).await;
            c.commit(1, &acme()[0]).await.unwrap();
            let l = c.node(1).unwrap().leader().unwrap();
            let [t, o] = [1, 2, 3]
                .into_iter()
                .filter(|&i| i != l)
                .collect::<Vec<_>>()[..]
            else {
                unreachable!()
            };
            let m = c.node(l).unwrap().raft.metrics().borrow_watched().clone();
            let req = || {
                let req = TransferLeaderRequest::<Types>::new(m.vote, t, m.last_applied);
                encode(&Msg::Transfer(req))
            };
            let target = c.node(t).unwrap();
            // sent by another than the leader it names: refused, and nothing changes
            let e = target
                .receive(o, req())
                .await
                .expect_err("taken from another");
            assert!(format!("{e:#}").contains("hands on"), "{e:#}");
            // a node rejoining, cleared by that very leader: refused too
            *target.gate.lock() = Gate::Floor {
                floor: m.vote,
                leader: Some(m.vote),
            };
            assert!(
                target.receive(l, req()).await.is_err(),
                "a rejoining node took it"
            );
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert_eq!(target.leader(), Some(l), "{t} took the leadership");
            // open again: taken from the leader, and it leads
            *target.gate.lock() = Gate::Open;
            target
                .receive(l, req())
                .await
                .expect("refused by an open node");
            let led = target.raft.wait(Some(Duration::from_secs(1)));
            assert!(
                led.metrics(|m| m.current_leader == Some(t), "led")
                    .await
                    .is_ok()
            );
        });
    }

    /// Why: who sent a message is known by its connection, and an election or a leader's entries
    /// were taken for the node they named all the same: any peer could depose a live leader in
    /// another's name, or replicate as it. Each is taken from the node it names alone.
    #[test]
    fn a_vote_and_a_leader_s_messages_are_taken_only_from_the_node_they_name() {
        paused(async {
            use openraft::async_runtime::watch::WatchReceiver;
            let c = Cluster::start(3).await;
            c.commit(1, &acme()[0]).await.unwrap();
            let l = c.node(1).unwrap().leader().unwrap();
            let others: Vec<u64> = [1, 2, 3].into_iter().filter(|&i| i != l).collect();
            let (t, o) = (c.node(others[0]).unwrap(), others[1]);
            let m = t.raft.metrics().borrow_watched().clone();
            let term = m.vote.leader_id().term + 5;
            let leads = openraft::Vote::new_committed(term, l);
            let messages = [
                Msg::Vote(VoteRequest::new(
                    openraft::Vote::new(term, l),
                    m.last_applied,
                )),
                Msg::Append(AppendEntriesRequest {
                    vote: leads,
                    prev_log_id: None,
                    entries: vec![],
                    leader_commit: None,
                }),
                Msg::Snapshot(leads, SnapshotMetaOf::<Types>::default()),
            ];
            for msg in &messages {
                let e = t.receive(o, encode(msg)).await.expect_err("taken");
                assert!(format!("{e:#}").contains("speaks for"), "{e:#}");
            }
            assert_eq!(t.raft.metrics().borrow_watched().vote, m.vote);
            // (from the node it names it is taken, as every replication here is)
            t.receive(l, encode(&messages[1])).await.unwrap();
            let vote = t.raft.metrics().borrow_watched().vote;
            assert_eq!(vote.leader_id().term, term);
        });
    }

    /// Why: a rejoin demotes the node it names, and a clear tells a leader that node's log
    /// went back. Asked by any peer for another (a late or replayed message), a healthy voter
    /// could be made a learner, for good if the handler is dropped after the demotion. A
    /// node asks them for itself alone.
    #[test]
    fn a_rejoin_or_a_clear_is_taken_only_from_the_node_it_names() {
        paused(async {
            use openraft::async_runtime::watch::WatchReceiver;
            let c = Cluster::start(3).await;
            c.commit(1, &acme()[0]).await.unwrap();
            let l = c.node(1).unwrap().leader().unwrap();
            let [x, y] = [1, 2, 3]
                .into_iter()
                .filter(|&i| i != l)
                .collect::<Vec<_>>()[..]
            else {
                unreachable!()
            };
            let leader = c.node(l).unwrap();
            let before = leader
                .raft
                .metrics()
                .borrow_watched()
                .membership_config
                .clone();
            for msg in [Msg::Rejoin(x), Msg::Clear(x, None)] {
                let e = leader
                    .receive(y, encode(&msg))
                    .await
                    .expect_err("taken from another");
                assert!(format!("{e:#}").contains("asks for"), "{e:#}");
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
            let after = leader
                .raft
                .metrics()
                .borrow_watched()
                .membership_config
                .clone();
            assert_eq!(after.log_id(), before.log_id(), "the membership changed");
        });
    }

    /// Why: a leader that cannot clear a rejoining node hands its leadership on. The hand-off
    /// must reach the voter it names: the network had no `transfer_leader`, the library's call
    /// was Unreachable, and the next leader was whoever's election timer ran out first, half
    /// a second of refused writes and more (the election range is 250 to 500 ms). Asked, the
    /// voter it names leads within a tenth of that.
    #[test]
    fn a_leader_that_cannot_clear_a_node_hands_its_leadership_to_the_voter_it_names() {
        paused(async {
            let c = Cluster::start(3).await;
            c.commit(1, &acme()[0]).await.unwrap();
            let l = c.node(1).unwrap().leader().unwrap();
            let w = [1, 2, 3].into_iter().find(|&i| i != l).unwrap();
            let to = handoff(&BTreeSet::from([1, 2, 3]), l, w).unwrap();
            // (w's log as a wiped node's: nothing, where the leader's replication went further)
            assert_eq!(c.node(l).unwrap().clear_local(w, None).await, None);
            let said = c.node(l).unwrap().diagnosis();
            assert!(said.contains("handoffs 1"), "{said}");
            let t = crate::clock::tokio_now();
            let target = c.node(to).unwrap();
            let led = target.raft.wait(Some(Duration::from_millis(500)));
            let led = led
                .metrics(
                    |m| m.current_leader == Some(to) && m.state.is_leader(),
                    "led",
                )
                .await;
            assert!(led.is_ok(), "{to} does not lead");
            let took = crate::clock::tokio_now() - t;
            assert!(took < Duration::from_millis(25), "{to} led after {took:?}");
        });
    }

    /// Why: a node of a first start whose probe round ends after the others formed rejoins
    /// as a learner, and the cluster tolerates one failure fewer until a leader promotes it
    /// (`MC_wiped_late`). The leader's replication to it had backed off while it refused
    /// appends, gated, and the leader waited out the backoff after clearing it: about 0.9 s.
    /// Cleared, its replication goes at once: promoted within a fifth of that.
    #[test]
    fn a_late_node_of_a_first_start_is_promoted_at_once_once_cleared() {
        paused(async {
            let n = 3;
            let planes = (0..n).map(|_| Arc::new(Plane::default())).collect();
            let c = Cluster {
                listed: Arc::new(Mutex::new(Some(vec![]))),
                holds: Default::default(),
                n,
                voters: (1..=n).collect(),
                net: Arc::default(),
                dir: tempfile::tempdir().unwrap(),
                planes,
            };
            *c.net.slow.lock() = Some((n, crate::clock::tokio_now() + Duration::from_millis(700)));
            for id in 1..=n {
                c.open(id).await;
            }
            let late = c.node(n).unwrap();
            for _ in 0..10_000 {
                if *late.gate.lock() != Gate::Shut {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let gate = *late.gate.lock();
            assert!(
                matches!(gate, Gate::Floor { .. }),
                "not a late node: {gate:?}"
            );
            let t = crate::clock::tokio_now();
            while late.rejoining() {
                assert!(
                    (crate::clock::tokio_now() - t) < Duration::from_secs(5),
                    "never promoted"
                );
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            assert!(
                (crate::clock::tokio_now() - t) < Duration::from_millis(180),
                "promoted after {:?}",
                (crate::clock::tokio_now() - t)
            );
            // (what a test whose plane did not form prints: one round cleared it, and the
            // rejoin it asked for promoted it)
            let said = late.diagnosis();
            let ok = [
                "clears 1 unclear 0 rejoins_failed 0",
                "gate Open",
                "learners []",
            ];
            assert!(ok.iter().all(|w| said.contains(w)), "{said}");
        });
    }

    /// Why: a late node of a first start is promoted however its first rejoin went. One
    /// whose rejoin failed (its leader out of reach past `PATIENCE`) asks to be cleared again,
    /// while it takes that leader's entries and commands keep coming: CI's second dump had a
    /// node rejoining for good beside a leader all knew.
    #[test]
    fn a_late_node_whose_rejoin_failed_is_promoted_while_commands_keep_coming() {
        paused(async {
            let n = 3;
            let planes = (0..n).map(|_| Arc::new(Plane::default())).collect();
            let c = Arc::new(Cluster {
                listed: Arc::new(Mutex::new(Some(vec![]))),
                holds: Default::default(),
                n,
                voters: (1..=n).collect(),
                net: Arc::default(),
                dir: tempfile::tempdir().unwrap(),
                planes,
            });
            *c.net.slow.lock() = Some((n, crate::clock::tokio_now() + Duration::from_millis(700)));
            for id in 1..=n {
                c.open(id).await;
            }
            let late = c.node(n).unwrap();
            // cleared by a leader, then cut off from it past its patience
            let leader = loop {
                if let Gate::Floor {
                    leader: Some(l), ..
                } = *late.gate.lock()
                {
                    break l.leader_id().node_id;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            };
            c.net.cut.lock().insert((leader.min(n), leader.max(n)));
            c.net.delay_ms.store(3, Ordering::Relaxed);
            let going = Arc::new(std::sync::atomic::AtomicBool::new(true));
            let commands = tokio::spawn({
                let (c, going) = (c.clone(), going.clone());
                async move {
                    let mut i = 0;
                    while going.load(Ordering::Relaxed) {
                        let id = format!("t{i}");
                        let _ = c
                            .node(leader)
                            .unwrap()
                            .propose(Command::CreateTenant { id })
                            .await;
                        i += 1;
                    }
                }
            });
            tokio::time::sleep(PATIENCE + Duration::from_secs(1)).await;
            c.net.cut.lock().clear();
            let t = crate::clock::tokio_now();
            while late.rejoining() && crate::clock::tokio_now() - t < Duration::from_secs(60) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            going.store(false, Ordering::Relaxed);
            let _ = commands.await;
            let said: Vec<String> = (1..=n).map(|i| c.node(i).unwrap().diagnosis()).collect();
            assert!(!late.rejoining(), "never promoted: {said:#?}");
        });
    }

    /// Why: a follower that held the log is wiped and starts on nothing, with no fault
    /// beside it. The leader's replication to it went further than its log does now: cleared
    /// as it was, the leader would see the log go back, where the library stops. Clear hands
    /// the leadership on instead, and the node rejoins.
    #[test]
    fn a_caught_up_follower_wiped_rejoins() {
        paused(async {
            let c = Cluster::start(3).await;
            let mut both = State::default();
            for cmd in acme() {
                c.commit(1, &cmd).await.unwrap();
                both.apply(&cmd).unwrap();
            }
            let l = c.node(1).unwrap().leader().unwrap();
            let w = [1, 2, 3].into_iter().find(|&i| i != l).unwrap();
            assert_eq!(*c.confirmed(w).await, both, "caught up before the wipe");
            c.wipe(w).await;
            // (what `leader0_control_rejoining` reads: a voter again only once settled)
            assert!(c.node(w).unwrap().rejoining(), "a wiped node not rejoining");
            c.settled().await;
            assert!(
                !c.node(w).unwrap().rejoining(),
                "rejoining after its rejoin"
            );
            for id in [1, 2, 3] {
                assert_eq!(*c.confirmed(id).await, both, "node {id}");
            }
        });
    }

    /// Why: the leader answers a rejoin once the promotion is committed, which the other
    /// voter is enough for: the node could say it rejoined "as a learner", and that it rejoins
    /// no more, while the entry that makes it a voter again was still on its way to it
    /// (`control.feature`, "rejoins as a learner", 4 of 89 runs). It has rejoined once its own
    /// log says what it is.
    #[test]
    fn a_wiped_voter_has_rejoined_once_its_own_log_makes_it_a_voter() {
        paused(async {
            let c = Cluster::start(3).await;
            for cmd in acme() {
                c.commit(1, &cmd).await.unwrap();
            }
            let l = c.node(1).unwrap().leader().unwrap();
            let w = [1, 2, 3].into_iter().find(|&i| i != l).unwrap();
            c.confirmed(w).await;
            // (under the leader's wait for an append's answer: late, not lost)
            *c.net.behind.lock() = (w, 100);
            c.wipe(w).await;
            for _ in 0..60_000 {
                if !c.node(w).unwrap().rejoining() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let node = c.node(w).unwrap();
            assert!(!node.rejoining(), "node {w} never rejoined");
            assert!(node.votes(), "rejoined as a learner: {:?}", node.members());
        });
    }

    /// Why: a node waited for its role and then read it again to say it: made a learner in
    /// between, by a rejoin the leader took twice, a voter said that it rejoined as a learner,
    /// and whoever waited for the other line waited for good. One marked says nothing yet.
    #[test]
    fn a_rejoined_node_s_role_is_the_one_its_log_gives() {
        let of = |voters: &[u64], mark: Rejoins| {
            let nodes = BTreeMap::from([(1, None), (2, mark)]);
            let voters = vec![voters.iter().copied().collect::<BTreeSet<u64>>()];
            role(&openraft::Membership::new(voters, nodes).unwrap(), 2)
        };
        assert_eq!(of(&[1, 2], None), Some("a voter"));
        assert_eq!(of(&[1, 2], Some(true)), Some("a voter"));
        assert_eq!(of(&[1], Some(true)), None, "demoted while it rejoins");
        assert_eq!(of(&[1], None), Some("a learner"));
    }

    /// Why: the cluster counts a rejoined voter once its promotion commits, before the node
    /// holds that entry. Gated till it did, the node voted for no one: with the leader lost
    /// in that window, the other voter had no majority (review of the fix above).
    #[test]
    fn a_rejoined_voter_votes_before_the_promotion_reaches_it() {
        paused(async {
            let c = Cluster::start(3).await;
            for cmd in acme() {
                c.commit(1, &cmd).await.unwrap();
            }
            let leader = c.node(1).unwrap().leader().unwrap();
            let w = [1, 2, 3].into_iter().find(|&i| i != leader).unwrap();
            c.confirmed(w).await;
            *c.net.behind.lock() = (w, 100);
            c.wipe(w).await;
            let wiped = c.node(w).unwrap();
            // (the node answered, so open, and not yet holding the promotion: the
            // wipe may have handed the leadership on, so whoever leads now)
            let t = crate::clock::tokio_now();
            let mut demoted = false;
            let l = loop {
                let led = [1, 2, 3]
                    .into_iter()
                    .filter(|&i| i != w)
                    .find(|&i| c.node(i).unwrap().led_at().is_some());
                if let Some(l) = led {
                    let voter = c.node(l).unwrap().members().voters.contains(&w);
                    demoted |= !voter;
                    let open = *wiped.gate.lock() == Gate::Open;
                    if demoted && voter && open && !wiped.votes() {
                        break l;
                    }
                }
                assert!(
                    crate::clock::tokio_now() - t < Duration::from_secs(60),
                    "no such window"
                );
                tokio::time::sleep(Duration::from_millis(1)).await;
            };
            let o = 6 - w - l;
            let other = c.node(o).unwrap();
            while !other.members().voters.contains(&w) {
                assert!(
                    crate::clock::tokio_now() - t < Duration::from_secs(60),
                    "{o} never heard"
                );
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            assert!(!wiped.votes(), "the window closed");
            // (what was on its way to the node is lost with the leader)
            c.cut(l, w);
            c.stop(l).await;
            c.net.behind.lock().1 = 0;
            let t = crate::clock::tokio_now();
            while other.leader().is_none_or(|x| x == l) {
                assert!(
                    crate::clock::tokio_now() - t < Duration::from_secs(4),
                    "no leader without {l}: {:?}",
                    wiped.members()
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });
    }

    /// Why: in a cluster of two, the leader has no other voter to hand its leadership to,
    /// and the wiped node votes for no one: it is the leader's replication that starts again
    /// from nothing, once (`allow_next_revert`), and the node rejoins.
    #[test]
    fn a_wiped_node_of_two_rejoins() {
        paused(async {
            let c = Cluster::start(2).await;
            let mut both = State::default();
            for cmd in acme() {
                c.commit(1, &cmd).await.unwrap();
                both.apply(&cmd).unwrap();
            }
            let l = c.node(1).unwrap().leader().unwrap();
            let w = 3 - l;
            assert_eq!(*c.confirmed(w).await, both, "caught up before the wipe");
            c.wipe(w).await;
            c.settled().await;
            for id in [1, 2] {
                assert_eq!(*c.confirmed(id).await, both, "node {id}");
            }
        });
    }

    /// An operator's change through node `via`, asked again while no leader answers (the one
    /// it knew may be stopped: an election takes a lease and more).
    async fn change(c: &Cluster, via: u64, ch: VoterChange) -> Result<(), String> {
        for _ in 0..20 {
            if let Ok(answer) = c.node(via).unwrap().change(ch).await {
                return answer.map(drop);
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        panic!("no leader in reach took {ch:?}");
    }

    /// Until node `id` has applied the membership `want` (a follower applies a change a little
    /// after its leader answered it).
    async fn roles_become(c: &Cluster, id: u64, want: (BTreeSet<u64>, BTreeSet<u64>)) {
        for _ in 0..100 {
            if roles(c, id) == want {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(roles(c, id), want, "node {id}");
    }

    /// The voters and learners node `id` has, as sets.
    fn roles(c: &Cluster, id: u64) -> (BTreeSet<u64>, BTreeSet<u64>) {
        let m = c.node(id).unwrap().members();
        (
            m.voters.into_iter().collect(),
            m.learners.into_iter().collect(),
        )
    }

    fn set<const K: usize>(ids: [u64; K]) -> BTreeSet<u64> {
        BTreeSet::from(ids)
    }

    /// Why: every node was a voter, for good: a write waited on a majority of all of them, and
    /// a dead node stayed a voter. Of five nodes, three vote and two are learners: the log goes
    /// on with a voter and both learners down, and stops with two voters down whatever the
    /// learners do, which never vote, lead or count toward a commit (the Voters model,
    /// `learners_uncounted`). (Failed first: there were no learners, every node a voter.)
    #[test]
    fn of_five_nodes_three_vote_and_the_learners_count_toward_no_commit() {
        paused(async {
            let c = Cluster::start_with(5, vec![1, 2, 3]).await;
            c.learners().await;
            for id in 1..=5 {
                roles_become(&c, id, (set([1, 2, 3]), set([4, 5]))).await;
            }
            // a learner asks the leader, as any node does
            c.commit(4, &acme()[0]).await.unwrap();
            assert!(!c.node(4).unwrap().votes() && c.node(1).unwrap().votes());
            c.stop(4).await;
            c.stop(5).await;
            c.stop(3).await;
            c.commit(1, &acme()[1]).await.unwrap();
            // two voters down: the learners up again do not make a majority
            c.open(4).await;
            c.open(5).await;
            c.stop(2).await;
            let refused = c.node(4).unwrap().propose(probe::command("bolt")).await;
            assert!(refused.is_err(), "committed by one voter and two learners");
            assert!(
                (4..=5).all(|id| c.node(id).unwrap().led_term().is_none()),
                "a learner leads"
            );
            c.mend().await;
            c.commit(1, &probe::command("bolt")).await.unwrap();
            assert_eq!(
                probe::count(&*c.confirmed(5).await),
                2,
                "the learner applies the log"
            );
        });
    }

    /// Why: a dead voter stayed one for good. The operator replaces it with a learner (a
    /// promotion, then the demotion: one voter at a time); the log goes on with the dead node
    /// still down and a second voter down too, and once the list leaves the node out its
    /// learner goes (`reconcile`).
    #[test]
    fn a_dead_voter_is_replaced_by_a_learner_and_then_leaves_with_the_list() {
        paused(async {
            let c = Cluster::start_with(5, vec![1, 2, 3]).await;
            c.learners().await;
            c.commit(1, &acme()[0]).await.unwrap();
            c.stop(3).await;
            let replace = VoterChange::Replace { dead: 3, with: 4 };
            assert_eq!(change(&c, 5, replace).await, Ok(()));
            for id in [1, 2, 4, 5] {
                roles_become(&c, id, (set([1, 2, 4]), set([3, 5]))).await;
            }
            c.stop(2).await;
            c.open(2).await;
            c.stop(1).await; // (with 3 down: 2 and 4 of the voters 1, 2, 4)
            c.commit(2, &acme()[1]).await.unwrap();
            c.open(1).await;
            // (a leader on its config's list, which the operator's may have added to, removes none:
            // MC_reconcile_by_config in crates/models/src/control.rs)
            let leads = |id: &u64| c.node(*id).is_some_and(|n| n.led_term().is_some());
            let l = [1, 2, 4].into_iter().find(leads).expect("a leader");
            let l = c.node(l).unwrap();
            l.reconcile(&set([1, 2, 4, 5]), false).await.unwrap();
            assert_eq!(
                l.members().learners,
                vec![3, 5],
                "removed by a config's list"
            );
            drop(l);
            c.reconcile(&set([1, 2, 4, 5])).await;
            roles_become(&c, 1, (set([1, 2, 4]), set([5]))).await;
        });
    }

    /// `replace_voter` as every node calls it after each confirmation, for `secs` seconds; the
    /// changes made.
    async fn replacing(
        c: &Cluster,
        list: &[(u64, &str)],
        grace: Duration,
        secs: u64,
    ) -> Vec<VoterChange> {
        let list = list.iter().map(|&(id, d)| (id, d.into())).collect();
        let mut made = vec![];
        for _ in 0..secs {
            let nodes: Vec<_> = c.net.nodes.lock().values().cloned().collect();
            for n in &nodes {
                made.extend(n.replace_voter(&list, true, grace).await.ok().flatten());
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
        made
    }

    const SPREAD: [(u64, &str); 5] = [(1, "a"), (2, "b"), (3, "c"), (4, "a"), (5, "c")];

    /// Why: a dead voter stayed one until an operator ran `voters --replace`, and a second
    /// voter down meanwhile stopped the control plane. The leader replaces one it has not heard
    /// from for the grace, not before, by the learner of the domain the dead one leaves empty,
    /// and the log then goes on with another voter down.
    #[test]
    fn a_voter_silent_for_the_grace_is_replaced_and_the_log_goes_on_without_another() {
        paused(async {
            let c = Cluster::start_with(5, vec![1, 2, 3]).await;
            c.learners().await;
            c.commit(1, &acme()[0]).await.unwrap();
            let grace = Duration::from_secs(30);
            assert_eq!(replacing(&c, &SPREAD, grace, 40).await, []);
            c.stop(3).await;
            assert_eq!(replacing(&c, &SPREAD, grace, 15).await, []);
            let made = replacing(&c, &SPREAD, grace, 45).await;
            assert_eq!(made, [VoterChange::Replace { dead: 3, with: 5 }]);
            for id in [1, 2, 4, 5] {
                roles_become(&c, id, (set([1, 2, 5]), set([3, 4]))).await;
            }
            c.stop(1).await;
            c.commit(2, &acme()[1]).await.unwrap();
        });
    }

    /// Why (review; VoterSwap's `rejoin_first`): of four voters, one's directory was lost and it
    /// died before it held the log again; with a second one dead the even set's demotion was
    /// asked of the voter for ever, and refused each time, as it would leave two. The one that
    /// was rejoining goes first, then the voter is replaced.
    #[test]
    fn a_node_dead_while_it_rejoined_holds_up_no_replacement() {
        paused(async {
            let c = Cluster::start_with(5, vec![1, 2, 3, 4]).await;
            c.learners().await;
            c.commit(1, &acme()[0]).await.unwrap();
            let leader = c.node(1).unwrap().leader().unwrap();
            let mut others = (1..=4).filter(|&v| v != leader);
            let (voter, rejoins) = (others.next().unwrap(), others.next_back().unwrap());
            // (as `rejoin_at` leaves it: marked, then demoted)
            let n = c.node(leader).unwrap();
            let mark = ChangeMembers::SetNodes(BTreeMap::from([(rejoins, Some(true))]));
            n.raft.change_membership(mark, true).await.unwrap();
            let demote = ChangeMembers::RemoveVoters(BTreeSet::from([rejoins]));
            n.raft.change_membership(demote, true).await.unwrap();
            drop(n);
            c.stop(rejoins).await;
            c.stop(voter).await;
            let made = replacing(&c, &SPREAD, Duration::from_secs(10), 40).await;
            let dead = voter;
            let want = [
                VoterChange::Demote(rejoins),
                VoterChange::Replace { dead, with: 5 },
            ];
            assert_eq!(made, want);
        });
    }

    /// Why (review): the leader counts another voter that rejoins as the voter it will be when it
    /// gives up on one that died rejoining, or it would ask for that for ever. An operator's
    /// demotion does not: with the setting off nothing changes, and it is refused where two
    /// voters would be left.
    #[test]
    fn an_operator_s_demotion_counts_no_voter_that_rejoins_and_the_leader_s_does() {
        paused(async {
            let c = Cluster::start_with(5, vec![1, 2, 3, 4]).await;
            c.learners().await;
            c.commit(1, &acme()[0]).await.unwrap();
            let leader = c.node(1).unwrap().leader().unwrap();
            let rejoin: Vec<u64> = (1..=4).filter(|&v| v != leader).skip(1).collect();
            // (as `rejoin_at` leaves each: marked, then demoted)
            let n = c.node(leader).unwrap();
            for &id in &rejoin {
                let mark = ChangeMembers::SetNodes(BTreeMap::from([(id, Some(true))]));
                n.raft.change_membership(mark, true).await.unwrap();
                let demote = ChangeMembers::RemoveVoters(BTreeSet::from([id]));
                n.raft.change_membership(demote, true).await.unwrap();
            }
            c.stop(rejoin[0]).await;
            let asked = n.change(VoterChange::Demote(rejoin[0])).await.unwrap();
            let why = asked.expect_err("demoted by an operator");
            assert!(why.contains("would leave 2 voters"), "{why}");
            drop(n);
            let made = replacing(&c, &SPREAD, Duration::from_secs(10), 40).await;
            assert_eq!(made, [VoterChange::Demote(rejoin[0])]);
        });
    }

    /// Why (mutants): the grace is a time to be passed, not one instant that a pass every few
    /// seconds would miss, nor one already up when it is reached: for a voter the list leaves
    /// out, and for one that was silent long before this leader first looked.
    #[test]
    fn a_voter_is_replaced_once_the_grace_is_passed_and_not_as_it_is_reached() {
        for listed in [false, true] {
            paused(async {
                let c = Cluster::start_with(5, vec![1, 2, 3]).await;
                c.learners().await;
                let grace = Duration::from_secs(30);
                let leader = c.node(1).unwrap().leader().unwrap();
                let out = (1..=3).find(|&v| v != leader).unwrap();
                if listed {
                    c.stop(out).await;
                    tokio::time::sleep(2 * grace).await;
                }
                let n = c.node(leader).unwrap();
                let list: BTreeMap<u64, String> = (SPREAD.into_iter())
                    .filter(|l| listed || l.0 != out)
                    .map(|(id, d)| (id, d.into()))
                    .collect();
                let look = || n.replace_voter(&list, true, grace);
                assert_eq!(look().await.unwrap(), None);
                tokio::time::sleep(grace).await;
                assert_eq!(look().await.unwrap(), None, "as it is reached");
                tokio::time::sleep(Duration::from_millis(2_500)).await;
                let made = look().await.unwrap();
                assert!(
                    matches!(made, Some(VoterChange::Replace { dead, .. }) if dead == out),
                    "{made:?}"
                );
            });
        }
    }

    /// Why (mutants): the voters may change between the leader's choice and its change. Giving up
    /// on the one node that rejoins, with two voters left, is refused to the leader too.
    #[test]
    fn the_leader_gives_up_on_no_rejoining_voter_that_leaves_two() {
        paused(async {
            let c = Cluster::start_with(4, vec![1, 2, 3]).await;
            c.learners().await;
            let leader = c.node(1).unwrap().leader().unwrap();
            let id = (1..=3).find(|&v| v != leader).unwrap();
            let n = c.node(leader).unwrap();
            let mark = ChangeMembers::SetNodes(BTreeMap::from([(id, Some(true))]));
            n.raft.change_membership(mark, true).await.unwrap();
            let demote = ChangeMembers::RemoveVoters(BTreeSet::from([id]));
            n.raft.change_membership(demote, true).await.unwrap();
            let asked = n.change_by(VoterChange::Demote(id), true).await.unwrap();
            let why = asked.expect("it leads").expect_err("two voters left");
            assert!(why.contains("would leave 2 voters"), "{why}");
        });
    }

    /// Why (review): a leader that had just started went by the list it held when it stopped,
    /// and took the vote of a voter a newer list had added. It waits the grace, three probes of
    /// its peers at the least, in which it learns their list.
    #[test]
    fn a_new_leader_waits_the_grace_before_its_list_takes_a_vote() {
        paused(async {
            let c = Cluster::start_with(5, vec![1, 2, 3]).await;
            c.learners().await;
            let grace = Duration::from_secs(30);
            let leader = c.node(1).unwrap().leader().unwrap();
            let out = (1..=3).find(|&v| v != leader).unwrap();
            let older: Vec<_> = SPREAD.into_iter().filter(|n| n.0 != out).collect();
            assert_eq!(replacing(&c, &older, grace, 15).await, []);
            let made = replacing(&c, &older, grace, 30).await;
            assert!(
                matches!(made[..], [VoterChange::Replace { dead, .. }] if dead == out),
                "{made:?}"
            );
        });
    }

    /// Why (review; VoterSwap's `up_only`): the learner of the emptiest domain down too, it was
    /// a choice the promotion refuses at every pass: the one that answers takes the place.
    #[test]
    fn a_learner_that_is_down_is_passed_over_for_one_that_answers() {
        paused(async {
            let c = Cluster::start_with(5, vec![1, 2, 3]).await;
            c.learners().await;
            c.stop(3).await;
            c.stop(5).await;
            let made = replacing(&c, &SPREAD, Duration::from_secs(10), 30).await;
            assert_eq!(made, [VoterChange::Replace { dead: 3, with: 4 }]);
        });
    }

    /// Why (VoterSwap's `finish`, `listed`): a leader lost between the promotion and the
    /// demotion leaves four voters, one dead: the next leader demotes it, and promotes no
    /// fifth. A voter the list leaves out is replaced though it answers, the leader itself too;
    /// with no operator's list nothing is left out.
    #[test]
    fn a_swap_half_made_is_finished_and_a_voter_the_list_leaves_out_is_replaced() {
        paused(async {
            let c = Cluster::start_with(5, vec![1, 2, 3]).await;
            c.learners().await;
            let grace = Duration::from_secs(10);
            change(&c, 1, VoterChange::Promote(4)).await.unwrap();
            assert_eq!(replacing(&c, &SPREAD, grace, 20).await, []);
            c.stop(3).await;
            let made = replacing(&c, &SPREAD, grace, 30).await;
            assert_eq!(made, [VoterChange::Demote(3)]);
            roles_become(&c, 1, (set([1, 2, 4]), set([3, 5]))).await;
            c.open(3).await;
            // (the leader is left out)
            let leads = |id: &u64| c.node(*id).is_some_and(|n| n.led_term().is_some());
            let l = [1, 2, 4].into_iter().find(leads).expect("a leader");
            let left: Vec<_> = SPREAD.into_iter().filter(|n| n.0 != l).collect();
            let by_config = left.iter().map(|&(id, d)| (id, d.into())).collect();
            let n = c.node(l).unwrap();
            let kept = n.replace_voter(&by_config, false, grace).await.unwrap();
            assert_eq!(kept, None, "left out by a config's list");
            drop(n);
            let made = replacing(&c, &left, grace, 20).await;
            assert!(
                matches!(made[..], [VoterChange::Replace { dead, .. }] if dead == l),
                "{made:?}"
            );
            assert_eq!(c.node(5).unwrap().members().voters.len(), 3);
            c.commit(5, &acme()[0]).await.unwrap();
        });
    }

    /// Why: an operator's change must leave the voters a majority can keep: one that is not
    /// a learner is not promoted, a learner that does not hold the log is not (a voter that
    /// lags holds back every commit it counts in), and a demotion that would leave fewer than
    /// three voters of five nodes is refused, until a learner is promoted first.
    #[test]
    fn a_change_that_would_weaken_the_voters_is_refused() {
        paused(async {
            let c = Cluster::start_with(5, vec![1, 2, 3]).await;
            c.learners().await;
            let n = c.node(1).unwrap();
            let why = |r: Result<(), String>| r.expect_err("a change done");
            // (done already: answered done, and nothing changed)
            assert_eq!(
                n.change(VoterChange::Promote(2)).await.unwrap().map(drop),
                Ok(())
            );
            assert_eq!(
                n.change(VoterChange::Demote(4)).await.unwrap().map(drop),
                Ok(())
            );
            roles_become(&c, 1, (set([1, 2, 3]), set([4, 5]))).await;
            assert!(
                why(n.change(VoterChange::Promote(9)).await.unwrap().map(drop))
                    .contains("no learner")
            );
            assert!(
                why(n.change(VoterChange::Demote(9)).await.unwrap().map(drop)).contains("no voter")
            );
            assert!(
                why(n.change(VoterChange::Demote(2)).await.unwrap().map(drop))
                    .contains("leave 2 voters")
            );
            let itself = VoterChange::Replace { dead: 2, with: 2 };
            assert!(why(n.change(itself).await.unwrap().map(drop)).contains("itself"));
            c.stop(5).await;
            // (unheard from for longer than a lease: down, for all the leader can tell)
            let lease = leader0_node::node::control_election_ms().1;
            tokio::time::sleep(Duration::from_millis(2 * lease)).await;
            let down = n.change(VoterChange::Promote(5)).await.unwrap().map(drop);
            assert!(why(down).contains("does not hold"));
            assert_eq!(
                roles(&c, 1).0,
                set([1, 2, 3]),
                "a refused change changed the voters"
            );
            c.open(5).await;
            assert_eq!(
                n.change(VoterChange::Promote(5)).await.unwrap().map(drop),
                Ok(())
            );
            assert_eq!(
                n.change(VoterChange::Promote(4)).await.unwrap().map(drop),
                Ok(())
            );
            assert_eq!(
                n.change(VoterChange::Demote(2)).await.unwrap().map(drop),
                Ok(())
            );
            roles_become(&c, 3, (set([1, 3, 4, 5]), set([2]))).await;
            c.commit(2, &acme()[0]).await.unwrap();
        });
    }

    /// Why: an upgraded cluster's log names every node a voter, and its configs now name three
    /// (the default): the log, not the config, says who votes, so nothing changes until an
    /// operator demotes, and a demotion of one voter at a time shrinks it.
    #[test]
    fn a_cluster_where_every_node_votes_keeps_them_until_an_operator_demotes() {
        paused(async {
            let mut c = Cluster::start(5).await;
            c.commit(1, &acme()[0]).await.unwrap();
            for id in 1..=5 {
                c.stop(id).await;
            }
            c.voters = vec![1, 2, 3];
            for id in 1..=5 {
                c.open(id).await;
            }
            c.learners().await;
            c.commit(2, &acme()[1]).await.unwrap();
            roles_become(&c, 4, (set([1, 2, 3, 4, 5]), set([]))).await;
            let n = c.node(3).unwrap();
            assert_eq!(
                n.change(VoterChange::Demote(5)).await.unwrap().map(drop),
                Ok(())
            );
            assert_eq!(
                n.change(VoterChange::Demote(4)).await.unwrap().map(drop),
                Ok(())
            );
            roles_become(&c, 1, (set([1, 2, 3]), set([4, 5]))).await;
            c.stop(4).await;
            c.stop(5).await;
            c.stop(1).await;
            c.commit(2, &probe::command("bolt")).await.unwrap();
        });
    }

    /// Why: a node that lost its directory came back a voter whatever it had been, and its
    /// rejoin counted every answer toward the half of the cluster it needs: a learner, which
    /// never voted, is in no majority it helped elect. A wiped learner rejoins a learner, and
    /// a wiped voter a voter, the half counted of the voters the answers name.
    #[test]
    fn a_wiped_learner_rejoins_a_learner_and_a_wiped_voter_a_voter() {
        paused(async {
            let c = Cluster::start_with(5, vec![1, 2, 3]).await;
            c.learners().await;
            c.commit(1, &acme()[0]).await.unwrap();
            c.wipe(5).await;
            c.settled().await;
            c.learners().await;
            roles_become(&c, 5, (set([1, 2, 3]), set([4, 5]))).await;
            assert!(!c.node(5).unwrap().votes());
            c.wipe(3).await;
            c.settled().await;
            c.learners().await;
            roles_become(&c, 3, (set([1, 2, 3]), set([4, 5]))).await;
            c.commit(3, &acme()[1]).await.unwrap();
        });
    }

    /// Why: the voters of a rejoin's half are those the answers name. Of five nodes, three of
    /// them voters, a wiped voter's answers from the two learners and one voter are not half
    /// the voters (one voter answered, the other in the majority it may have helped elect
    /// unheard): it asks again. Counted as every node's answers, three of four were half of five.
    #[test]
    fn a_learner_s_answer_counts_toward_no_half() {
        let c = openraft::Vote::new_committed(4, 1);
        let voters = vec![1, 2, 3];
        let a = |id| (id, (c, Some(9), false, voters.clone()));
        let first = set([1, 2, 3]);
        assert_eq!(told(&[a(2), a(4), a(5)], 4, &NONE, &first), None);
        assert_eq!(
            told(&[a(1), a(2), a(4)], 4, &NONE, &first),
            Some(Gate::Floor {
                floor: c,
                leader: None
            })
        );
        // a first start waits while a peer's config names other voters
        let pristine =
            |id, voters: Vec<u64>| (id, (openraft::Vote::new(0, id), None, true, voters));
        let agree = [pristine(2, vec![1, 2, 3]), pristine(3, vec![1, 2, 3])];
        assert_eq!(told(&agree, 2, &NONE, &first), Some(Gate::Open));
        let other = [pristine(2, vec![1, 2, 3]), pristine(3, vec![1, 2])];
        assert_eq!(
            told(&other, 2, &NONE, &first),
            None,
            "a first start on two first entries"
        );
    }

    /// No node beyond the configs' (`told`).
    const NONE: BTreeSet<u64> = BTreeSet::new();

    /// Why (review): the half was counted of all the voters the answers name, as one set. A
    /// voter replaced since names the voters it knew and made up the half, and so did a deposed
    /// leader with the voter whose addition it never committed: the newest leader the wiped
    /// node helped elect went unheard, the floor was under it, and the node's answers let the
    /// deposed one commit over it (crates/models/src/voters.rs, `MC_voters_wiped_half_of_all`).
    /// A majority of each set an answer names is asked for, or every other node.
    #[test]
    fn a_floor_takes_a_majority_of_each_voter_set_named() {
        let first = set([1, 2, 3]);
        let v = |term, node| openraft::Vote::new_committed(term, node);
        let a = |id, vote, voters: &[u64]| (id, (vote, Some(9), false, voters.to_vec()));
        let floor = |floor| {
            Some(Gate::Floor {
                floor,
                leader: None,
            })
        };
        // 4 took 3's place and is wiped; it helped elect node 1, unheard
        let (old, new) = ([1, 2, 3], [1, 2, 4]);
        let replaced = [a(2, v(1, 2), &new), a(3, v(1, 2), &old)];
        assert_eq!(
            told(&replaced, 3, &NONE, &first),
            None,
            "a replaced voter's word"
        );
        let heard = [
            a(1, v(2, 1), &new),
            replaced[0].clone(),
            replaced[1].clone(),
        ];
        assert_eq!(told(&heard, 3, &NONE, &first), floor(v(2, 1)));
        assert_eq!(told(&heard[..2], 3, &NONE, &first), floor(v(2, 1)));
        // 2 is wiped; it helped elect node 3, unheard. Node 1, deposed, had added voter 4
        let four = [1, 2, 3, 4];
        let deposed = [a(1, v(1, 1), &four), a(4, v(1, 1), &four)];
        assert_eq!(
            told(&deposed, 3, &NONE, &first),
            None,
            "half of four voters"
        );
        // a cluster of two: the other node is every other one
        let two = set([1, 2]);
        assert_eq!(
            told(&[a(1, v(1, 1), &[1, 2])], 1, &NONE, &two),
            floor(v(1, 1))
        );
        // a set the cluster has grown from: a node that lags is not enough alone, whether it
        // names two voters or one (`MC_voters_wiped_grown`, `MC_voters_wiped_grown_from_two`)
        assert_eq!(
            told(&[a(2, v(1, 1), &[1, 2])], 3, &NONE, &two),
            None,
            "of two"
        );
        assert_eq!(
            told(&[a(4, v(1, 1), &[1])], 3, &NONE, &set([1])),
            None,
            "of one"
        );
        let all = [
            a(2, v(1, 1), &[1, 2]),
            a(3, v(2, 3), &new),
            a(4, v(1, 1), &new),
        ];
        assert_eq!(
            told(&all, 3, &NONE, &two),
            floor(v(2, 3)),
            "every other node's word"
        );
        // node 4, of the operator's list alone, does not answer: not every other node. Its answer
        // holds back no first start, whatever its config names
        let four = set([4]);
        assert_eq!(
            told(&[a(2, v(1, 1), &[1, 2])], 1, &four, &two),
            None,
            "beyond"
        );
        let fresh = |id, voters: &[u64]| {
            let vote = openraft::Vote::new(0, id);
            (id, (vote, None, true, voters.to_vec()))
        };
        let start = [fresh(2, &[1, 2]), fresh(4, &[4])];
        assert_eq!(told(&start, 1, &four, &two), Some(Gate::Open));
        let both = [a(2, v(1, 1), &[1, 2]), a(4, v(2, 4), &[1, 2, 4])];
        assert_eq!(told(&both, 1, &four, &two), floor(v(2, 4)), "each answers");
        // (silent, it may hold the log of a cluster there is: an operator gave it a list)
        assert_eq!(told(&start[..1], 1, &four, &two), None, "a second cluster");
        assert_eq!(
            told(&[], 0, &four, &set([1])),
            None,
            "a second cluster of one"
        );
    }

    /// Why: a node of the release before reads `state.redb` of format 2 or 3 and takes every
    /// node of its config for a voter; a store whose log made a learner is format 4, which it
    /// refuses. A cluster where every node votes stays format 2, and rolls back. (N-1: format
    /// 2 and 3 stores are read; format 5 and 1 are refused.)
    #[test]
    fn a_store_whose_log_made_a_learner_is_format_4_and_one_where_every_node_votes_is_not() {
        let format = |dir: &Path| {
            let db = redb::Database::open(dir.join("state.redb")).unwrap();
            let tx = db.begin_read().unwrap();
            let meta = tx.open_table(META).unwrap();
            meta.get("format").unwrap().unwrap().value().to_vec()
        };
        paused(async {
            let c = Cluster::start_with(4, vec![1, 2, 3]).await;
            c.learners().await;
            c.commit(1, &acme()[0]).await.unwrap();
            let all = Cluster::start(3).await;
            all.commit(1, &acme()[0]).await.unwrap();
            for id in 1..=4 {
                c.stop(id).await;
                assert_eq!(format(&c.dir.path().join(id.to_string())), [4], "node {id}");
            }
            for id in 1..=3 {
                all.stop(id).await;
                let dir = all.dir.path().join(id.to_string());
                assert_eq!(format(&dir), [2], "node {id}");
                open_db(&dir).unwrap();
                for (f, readable) in [(1u8, false), (3, true), (4, true), (5, false)] {
                    let db = redb::Database::open(dir.join("state.redb")).unwrap();
                    let tx = db.begin_write().unwrap();
                    tx.open_table(META)
                        .unwrap()
                        .insert("format", [f].as_slice())
                        .unwrap();
                    tx.commit().unwrap();
                    drop(db);
                    assert_eq!(open_db(&dir).is_ok(), readable, "format {f}");
                }
            }
        });
    }

    /// Why (review): a change made in steps was asked again whole on the next leader when
    /// leadership went between them, and refused there ("no voter") though the log held it:
    /// demoting the leader always took that path. A change is what the log ends up holding: a
    /// step the log already shows is done, so the leader demoted, or a change asked again, is
    /// answered done.
    #[test]
    fn a_change_asked_again_or_of_the_leader_is_answered_done() {
        paused(async {
            let c = Cluster::start_with(5, vec![1, 2, 3]).await;
            c.learners().await;
            assert_eq!(change(&c, 1, VoterChange::Promote(4)).await, Ok(()));
            assert_eq!(
                change(&c, 1, VoterChange::Promote(4)).await,
                Ok(()),
                "asked again"
            );
            let leader = c.node(1).unwrap().leader().unwrap();
            assert_eq!(change(&c, 5, VoterChange::Demote(leader)).await, Ok(()));
            let left: BTreeSet<u64> = set([1, 2, 3, 4])
                .into_iter()
                .filter(|&v| v != leader)
                .collect();
            assert_eq!(roles(&c, 5).0, left);
            assert_eq!(
                change(&c, 5, VoterChange::Demote(leader)).await,
                Ok(()),
                "asked again"
            );
            let replace = VoterChange::Replace {
                dead: *left.iter().next().unwrap(),
                with: leader,
            };
            assert_eq!(change(&c, 5, replace).await, Ok(()));
            assert_eq!(change(&c, 5, replace).await, Ok(()), "asked again");
            c.commit(5, &acme()[0]).await.unwrap();
        });
    }

    /// Why (review): `reconcile` removed every learner the list left out, a voter its rejoin had
    /// just demoted among them: a list without it, or a stale one, took a voter out with no
    /// operator. A learner marked as rejoining stays; and a leader cut off from the voters is
    /// not held in `reconcile`, whose caller confirms the node's copy next.
    #[test]
    fn reconcile_keeps_a_rejoining_voter_and_waits_no_longer_than_its_patience() {
        paused(async {
            let c = Cluster::start_with(4, vec![1, 2, 3]).await;
            c.learners().await;
            c.commit(1, &acme()[0]).await.unwrap();
            let leader = c.node(1).unwrap().leader().unwrap();
            let voter = (1..=3).find(|&v| v != leader).unwrap();
            // (as `rejoin_at` leaves it: marked, then demoted)
            let n = c.node(leader).unwrap();
            let mark = ChangeMembers::SetNodes(BTreeMap::from([(voter, Some(true))]));
            n.raft.change_membership(mark, true).await.unwrap();
            let demote = ChangeMembers::RemoveVoters(BTreeSet::from([voter]));
            n.raft.change_membership(demote, true).await.unwrap();
            let without: BTreeSet<u64> = (1..=4).filter(|&v| v != voter).collect();
            n.reconcile(&without, true).await.unwrap();
            assert!(
                roles(&c, leader).1.contains(&voter),
                "a rejoining voter removed"
            );
            // a node new to the list, and the leader cut off from every other node
            for id in (1..=4).filter(|&id| id != leader) {
                c.cut(leader, id);
            }
            let t = crate::clock::tokio_now();
            let _ = n.reconcile(&set([1, 2, 3, 4, 7]), true).await;
            let took = crate::clock::tokio_now() - t;
            assert!(took <= PATIENCE + Duration::from_secs(1), "{took:?}");
        });
    }

    /// Why (review): a node the list added, a learner that no config of the older nodes names,
    /// was refused a rejoin ("no other node of this cluster") after its directory was lost, and
    /// stayed gated for good. The leader takes a rejoin of any node its log has.
    #[test]
    fn a_learner_no_older_config_names_rejoins() {
        paused(async {
            let mut c = Cluster::start_with(3, vec![1, 2, 3]).await;
            c.n = 4;
            c.planes.push(Arc::new(Plane::default()));
            // (the list the leader goes by names it: `reconcile` adds it, and it is taken)
            c.open(4).await;
            c.learners().await;
            c.settled().await;
            c.commit(1, &acme()[0]).await.unwrap();
            assert!(!c.node(1).unwrap().nodes.contains(&4));
            c.wipe(4).await;
            c.settled().await;
            roles_become(&c, 4, (set([1, 2, 3]), set([4]))).await;
        });
    }

    /// Why (review): a change the library refused because another was under way (`InProgress`:
    /// the leader's own `reconcile`, a rejoin, another operator) was an error to the operator,
    /// with a replacement half made. Changes asked at once are each made, one after the other.
    #[test]
    fn changes_asked_at_once_are_each_made() {
        paused(async {
            let c = Cluster::start_with(5, vec![1, 2, 3]).await;
            c.learners().await;
            let ask = |ch| {
                let n = c.node(1).unwrap();
                async move { n.change(ch).await.unwrap().map(drop) }
            };
            let (a, b) = tokio::join!(ask(VoterChange::Promote(4)), ask(VoterChange::Promote(5)));
            assert_eq!((a, b), (Ok(()), Ok(())));
            roles_become(&c, 2, (set([1, 2, 3, 4, 5]), set([]))).await;
            let (a, b) = tokio::join!(ask(VoterChange::Demote(4)), ask(VoterChange::Demote(5)));
            assert_eq!((a, b), (Ok(()), Ok(())));
            roles_become(&c, 2, (set([1, 2, 3]), set([4, 5]))).await;
            // (a node that does not lead does nothing, and says so)
            let follower = (1..=5)
                .find(|&id| c.node(id).unwrap().led_term().is_none())
                .unwrap();
            let n = c.node(follower).unwrap();
            assert_eq!(n.change_local(VoterChange::Promote(4)).await.unwrap(), None);
            assert!(n.reconcile(&set([1, 2, 3, 4, 5, 6]), true).await.is_ok());
        });
    }

    /// Why: the voters are the log's first entry, the same on every node: a node whose config
    /// names others is told so, and no first start is taken while two configs disagree; once
    /// the config is mended the cluster forms.
    #[test]
    fn no_first_start_is_taken_while_two_configs_name_other_voters() {
        paused(async {
            let mut c = Cluster {
                listed: Arc::new(Mutex::new(Some(vec![]))),
                holds: Default::default(),
                n: 3,
                voters: vec![1, 2, 3],
                net: Arc::default(),
                dir: tempfile::tempdir().unwrap(),
                planes: (0..3).map(|_| Arc::new(Plane::default())).collect(),
            };
            c.open(1).await;
            c.open(2).await;
            c.voters = vec![1, 2];
            c.open(3).await;
            tokio::time::sleep(Duration::from_secs(5)).await;
            let gated = (1..=3).all(|id| *c.node(id).unwrap().gate.lock() != Gate::Open);
            assert!(gated, "a first start on two first entries");
            c.stop(3).await;
            c.voters = vec![1, 2, 3];
            c.open(3).await;
            c.settled().await;
            c.commit(3, &acme()[0]).await.unwrap();
        });
    }

    /// Why: a voter that rejoined is marked in the membership (`Rejoins`), so that a leader
    /// after one whose answer was lost promotes it too; demoted by an operator it must lose
    /// the mark, or wiped again it would come back a voter the operator took out of the set.
    /// And a leader that drains hands its leadership to a voter of the log, not to a learner.
    #[test]
    fn a_voter_demoted_after_a_rejoin_rejoins_a_learner_and_a_leader_hands_off_to_a_voter() {
        paused(async {
            let c = Cluster::start_with(5, vec![1, 2, 3]).await;
            c.learners().await;
            c.commit(1, &acme()[0]).await.unwrap();
            c.wipe(3).await;
            c.settled().await;
            c.learners().await;
            assert!(
                c.node(1).unwrap().marked(3),
                "a rejoined voter keeps its mark"
            );
            assert_eq!(
                change(&c, 1, VoterChange::Replace { dead: 3, with: 4 }).await,
                Ok(())
            );
            assert!(!c.node(1).unwrap().marked(3));
            c.wipe(3).await;
            c.settled().await;
            c.learners().await;
            roles_become(&c, 3, (set([1, 2, 4]), set([3, 5]))).await;
            // the leader drains: another voter leads
            let leader = c.node(1).unwrap().leader().unwrap();
            let gone = c.node(leader).unwrap();
            gone.leave().await;
            // (handed on before it stopped: another voter leads at once, no election's timer)
            assert!(gone.stopped(), "a node that left runs on");
            let other = (1..=5).find(|&id| id != leader).unwrap();
            let handed = c.node(other).unwrap().leader();
            assert!(
                handed.is_some_and(|l| l != leader),
                "{handed:?} leads after the leave"
            );
            c.net.nodes.lock().remove(&leader);
            let next = c.commit(5, &acme()[1]).await;
            assert!(next.is_ok());
            let now = c.node(5).unwrap().leader().unwrap();
            assert!(now != leader && [1, 2, 4].contains(&now), "{now} leads");
        });
    }

    /// Why: a rejoin's answer may be lost after the leader demoted the node: the node asks
    /// again, of this leader or the next, which finds it a learner. The mark the demotion
    /// left says it was a voter, and it is promoted, not left a learner for good.
    #[test]
    fn a_voter_whose_rejoin_answer_was_lost_after_its_demotion_is_promoted() {
        paused(async {
            let c = Cluster::start_with(5, vec![1, 2, 3]).await;
            c.learners().await;
            c.commit(1, &acme()[0]).await.unwrap();
            let leader = c.node(1).unwrap().leader().unwrap();
            let voter = (1..=3).find(|&v| v != leader).unwrap();
            // (as the first rejoin left it: marked, demoted, and the node's answer lost)
            let n = c.node(leader).unwrap();
            let mark = ChangeMembers::SetNodes(BTreeMap::from([(voter, Some(true))]));
            n.raft.change_membership(mark, true).await.unwrap();
            let demote = ChangeMembers::RemoveVoters(BTreeSet::from([voter]));
            n.raft.change_membership(demote, true).await.unwrap();
            c.wipe(voter).await;
            c.settled().await;
            roles_become(&c, leader, (set([1, 2, 3]), set([4, 5]))).await;
        });
    }

    /// Why (second review): a wiped voter asked only the nodes of its config: with a voter a
    /// newer list added among the voters, it found too few of them for its half and stayed
    /// gated for good. It asks the voters the answers name too.
    #[test]
    fn a_wiped_voter_asks_the_voters_a_newer_list_added() {
        paused(async {
            let mut c = Cluster::start_with(3, vec![1, 2, 3]).await;
            c.n = 4;
            c.planes.push(Arc::new(Plane::default()));
            c.open(4).await;
            c.learners().await;
            c.settled().await;
            assert_eq!(
                change(&c, 3, VoterChange::Replace { dead: 2, with: 4 }).await,
                Ok(())
            );
            c.stop(2).await;
            // (its config names nodes 1 to 3 alone)
            c.n = 3;
            c.wipe(1).await;
            c.n = 4;
            c.settled().await;
            roles_become(&c, 1, (set([1, 3, 4]), set([2]))).await;
        });
    }

    /// Why (review): a cluster of two grew by the operator's list. The follower, down since
    /// before node 3 became a voter, names nodes 1 and 2 the voters, all the wiped leader's
    /// config names too: alone it was "every other node", and node 3, which the wiped node may
    /// have helped elect since, went unheard. The operator's list names it: it is waited for.
    #[test]
    fn a_wiped_voter_of_a_cluster_grown_by_a_list_waits_for_the_node_added() {
        paused(async {
            let mut c = Cluster::start(2).await;
            c.n = 3;
            c.planes.push(Arc::new(Plane::default()));
            c.open(3).await;
            c.learners().await;
            c.settled().await;
            c.commit(1, &acme()[0]).await.unwrap();
            let leads = |id: &u64| c.node(*id).is_some_and(|n| n.led_term().is_some());
            let l = [1, 2].into_iter().find(leads).expect("a leader");
            // (the other confirmed it led, and is gone before the change reaches it: the step
            // after `change_local`'s check)
            c.stop(3 - l).await;
            let add = ChangeMembers::AddVoterIds(set([3]));
            let leader = c.node(l).unwrap();
            leader.raft.change_membership(add, true).await.unwrap();
            drop(leader);
            c.stop(3).await;
            c.n = 2;
            c.open(3 - l).await;
            *c.listed.lock() = Some(vec![1, 2, 3]);
            c.wipe(l).await;
            tokio::time::sleep(Duration::from_secs(20)).await;
            assert_eq!(*c.node(l).unwrap().gate.lock(), Gate::Shut, "a floor");
            c.n = 3;
            c.open(3).await;
            c.settled().await;
            roles_become(&c, l, (set([1, 2, 3]), set([]))).await;
        });
    }

    /// Why (review): a cluster of one, whose config names no other node, grew by the operator's
    /// list. Wiped, the node settled before it listened, as one with no one to ask: it formed a
    /// cluster of its own again, or, hearing of the log, waited for a leader that could not
    /// reach it. It asks the list's nodes as any node does, and the list as it is by then.
    #[test]
    fn a_wiped_voter_whose_config_names_it_alone_rejoins_by_the_list() {
        paused(async {
            let mut c = Cluster::start(1).await;
            c.commit(1, &acme()[0]).await.unwrap();
            for id in [2, 3] {
                c.n = id;
                c.planes.push(Arc::new(Plane::default()));
                c.open(id).await;
                c.learners().await;
                c.settled().await;
                assert_eq!(change(&c, 1, VoterChange::Promote(id)).await, Ok(()));
            }
            c.n = 1;
            *c.listed.lock() = Some(vec![1, 2]);
            c.stop(2).await;
            // (it opens, and so listens, before it has settled)
            let opened = tokio::time::timeout(Duration::from_secs(60), c.wipe(1)).await;
            opened.expect("settles before it listens");
            tokio::time::sleep(Duration::from_secs(20)).await;
            assert_eq!(*c.node(1).unwrap().gate.lock(), Gate::Shut, "settled alone");
            // (the list this node goes by changes as it asks)
            *c.listed.lock() = Some(vec![1, 2, 3]);
            c.open(2).await;
            c.settled().await;
            roles_become(&c, 1, (set([1, 2, 3]), set([]))).await;
        });
    }

    /// Why (mutants): a node with no one to ask has settled when it is open: a cluster of one takes
    /// its first command at once, not after a task of its own.
    #[test]
    fn a_node_alone_has_settled_when_it_opens() {
        paused(async {
            let c = Cluster::start(1).await;
            c.wipe(1).await;
            assert_eq!(*c.node(1).unwrap().gate.lock(), Gate::Open);
        });
    }

    /// Why (mutants): the node that leads may be one no answer named when the floor was taken: a
    /// voter added since, whom the operator's list alone names to a wiped node. It is asked for
    /// its word too, or the node waits for ever beside a leader.
    #[test]
    fn a_wiped_voter_asks_a_leader_only_the_list_names() {
        paused(async {
            let mut c = Cluster::start_with(3, vec![1, 2, 3]).await;
            c.n = 4;
            c.planes.push(Arc::new(Plane::default()));
            c.open(4).await;
            c.learners().await;
            c.settled().await;
            c.commit(1, &acme()[0]).await.unwrap();
            // (its config names nodes 1 to 3 alone; the other two answer, and elect no leader)
            c.n = 3;
            *c.listed.lock() = Some(vec![1, 2, 3, 4]);
            c.cut(2, 3);
            c.wipe(1).await;
            c.n = 4;
            tokio::time::sleep(Duration::from_secs(20)).await;
            let gate = *c.node(1).unwrap().gate.lock();
            assert!(matches!(gate, Gate::Floor { leader: None, .. }), "{gate:?}");
            // (out of its hearing, node 4 takes node 2's place and leads)
            c.net.cut.lock().clear();
            c.cut(1, 2);
            c.cut(1, 3);
            let replace = VoterChange::Replace { dead: 2, with: 4 };
            assert_eq!(change(&c, 3, replace).await, Ok(()));
            c.stop(2).await;
            for _ in 0..60 {
                if c.node(4).unwrap().led_term().is_some() {
                    break;
                }
                let _ = c.node(3).unwrap().raft.trigger().transfer_leader(4).await;
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            assert!(c.node(4).unwrap().led_term().is_some(), "node 4 leads");
            c.net.cut.lock().clear();
            c.settled().await;
            roles_become(&c, 1, (set([1, 3, 4]), set([2]))).await;
        });
    }

    /// Why (review): of two voters, a wiped one waits for every node it knows of, a node of the
    /// operator's list that is gone among them, and the operator's way out is a list without it:
    /// the list is read each time the node asks. A node that is stopping has no list to read,
    /// which is not a list that names no one: settled on that, it had a floor on one answer. Its
    /// log names the node it waits for each minute, and not one that answers at once.
    #[test]
    fn a_wiped_voter_of_two_waits_for_a_node_until_the_list_leaves_it_out() {
        paused(async {
            let c = Cluster::start(2).await;
            c.commit(1, &acme()[0]).await.unwrap();
            let leads = |id: &u64| c.node(*id).is_some_and(|n| n.led_term().is_some());
            let l = [1, 2].into_iter().find(leads).expect("a leader");
            let w = 3 - l;
            *c.listed.lock() = Some(vec![1, 2, 4]);
            let said = Said::default();
            let _sub = said.listen();
            let lines = || said.count("waits for nodes {4}");
            c.wipe(w).await;
            tokio::time::sleep(PATIENCE / 2).await;
            assert_eq!(
                said.count("waits for nodes"),
                0,
                "nodes that start together"
            );
            tokio::time::sleep(PATIENCE).await;
            assert_eq!(lines(), 1);
            tokio::time::sleep(Duration::from_secs(60)).await;
            assert_eq!((lines(), said.count("waits for nodes")), (2, 2));
            for listed in [Some(vec![1, 2, 4]), None] {
                *c.listed.lock() = listed.clone();
                tokio::time::sleep(Duration::from_secs(20)).await;
                let gate = *c.node(w).unwrap().gate.lock();
                assert_eq!(gate, Gate::Shut, "by the list {listed:?}");
            }
            *c.listed.lock() = Some(vec![1, 2]);
            c.settled().await;
            roles_become(&c, w, (set([1, 2]), set([]))).await;
        });
    }

    /// What the tests' nodes log.
    #[derive(Clone, Default)]
    struct Said(Arc<Mutex<Vec<u8>>>);

    impl Said {
        /// Holds what this thread's nodes log until the guard is dropped.
        fn listen(&self) -> tracing::subscriber::DefaultGuard {
            let writer = self.clone();
            let sub = tracing_subscriber::fmt().with_writer(move || writer.clone());
            tracing::subscriber::set_default(sub.finish())
        }

        /// How many times `text` was logged.
        fn count(&self, text: &str) -> usize {
            String::from_utf8_lossy(&self.0.lock())
                .matches(text)
                .count()
        }
    }

    impl std::io::Write for Said {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            self.0.lock().extend_from_slice(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Why (the Suspend model, `wiped` and `until_copy`, `MC_suspend_rejoined`): the node had
    /// said that it goes by the suspension, and an operator copies the prefix on its word.
    /// Its directory lost, it admits nothing until it has confirmed a copy: not once it has
    /// rejoined, with some of the log back, nor when it is started again then. A first start,
    /// which has nothing to have forgotten, admits what comes.
    #[test]
    fn a_wiped_node_that_rejoined_admits_nothing_until_it_has_a_copy() {
        paused(async {
            let c = Cluster::start(3).await;
            let at = |id: u64, s: &str| c.node(id).unwrap().suspended_unconfirmed(s);
            assert_eq!(
                [1, 2, 3].map(|id| at(id, "a/s")),
                [None; 3],
                "a first start"
            );
            c.commit(1, &acme()[0]).await.unwrap();
            let suspend = Command::Suspend {
                prefixes: vec!["a/".into()],
                level: Some(Level::Writes),
                token: 1,
                take: false,
            };
            c.commit(1, &suspend).await.unwrap();
            c.wipe(3).await;
            assert_eq!(at(3, "b/s"), Some(Level::Reads), "wiped");
            c.settled().await;
            assert_eq!(at(3, "b/s"), Some(Level::Reads), "rejoined");
            c.stop(3).await;
            c.open(3).await;
            assert_eq!(at(3, "b/s"), Some(Level::Reads), "started again");
            c.confirmed(3).await;
            assert_eq!(at(3, "b/s"), None, "with a copy");
            c.stop(3).await;
            c.open(3).await;
            assert_eq!((at(3, "a/s"), at(3, "b/s")), (Some(Level::Reads), None));
        });
    }

    /// Why: two nodes whose directories were lost, that hear only each other, took the cluster
    /// for a new one; while a first start serves its clients with a node still to come.
    #[test]
    fn most_nodes_have_to_know_of_no_log() {
        let first = (1..=5).filter(|&n| most(n, 5)).collect::<Vec<_>>();
        assert_eq!(first, [3, 4, 5]);
        assert!(most(1, 1) && !most(1, 2) && most(2, 3));
    }

    /// Why (review): the leader of two voters, wiped, has the other's word for its floor and
    /// waits for a leader that the other cannot become without its vote: a limit told in the
    /// spec, not a floor passed over. Its log says so each minute, and not while an election may
    /// still end the wait (review: it said so within one).
    #[test]
    fn a_wiped_leader_of_two_waits_for_a_leader_and_votes_for_none() {
        paused(async {
            let c = Cluster::start(2).await;
            c.commit(1, &acme()[0]).await.unwrap();
            let leads = |id: &u64| c.node(*id).is_some_and(|n| n.led_term().is_some());
            let l = [1, 2].into_iter().find(leads).expect("a leader");
            let said = Said::default();
            let _sub = said.listen();
            let lines = || said.count("waits for a leader");
            c.wipe(l).await;
            tokio::time::sleep(Duration::from_secs(8)).await;
            assert_eq!(lines(), 0, "within an election");
            tokio::time::sleep(Duration::from_secs(52)).await;
            assert_eq!(lines(), 1);
            tokio::time::sleep(Duration::from_secs(60)).await;
            assert_eq!(lines(), 2, "still waiting, a minute on");
            let n = c.node(l).unwrap();
            let gate = *n.gate.lock();
            assert!(matches!(gate, Gate::Floor { leader: None, .. }), "{gate:?}");
            assert!(n.unclear.load(Ordering::Relaxed) > 0);
            assert!([1, 2].iter().all(|id| !leads(id)), "a leader of one vote");
        });
    }

    /// Why (review): a leader lost after one was found is an election's wait again, which the log
    /// says nothing of until it has lasted: the time is counted from when the node last waited
    /// for none.
    #[test]
    fn a_wait_that_ended_is_not_said_until_the_next_has_lasted() {
        paused(async {
            let mut at = crate::clock::tokio_now() + PATIENCE;
            tokio::time::sleep(2 * PATIENCE).await;
            assert!(!due(false, PATIENCE, &mut at), "it waits for none");
            assert!(!due(true, PATIENCE, &mut at), "it waits since now");
            tokio::time::sleep(PATIENCE).await;
            assert!(due(true, PATIENCE, &mut at));
            tokio::time::sleep(Duration::from_secs(59)).await;
            assert!(!due(true, PATIENCE, &mut at), "said already");
            tokio::time::sleep(Duration::from_secs(1)).await;
            assert!(due(true, PATIENCE, &mut at));
        });
    }

    /// Why (review): a node that waits says for whom, or an operator has no way to tell a
    /// cluster that forms from one that never will. A rejoin waits for the nodes gated too; a
    /// first start, whose nodes all are, named every healthy one.
    #[test]
    fn a_node_that_settles_waits_for_those_whose_answer_it_lacks() {
        let heard = openraft::Vote::new_committed(1, 2);
        let fresh = |id| (id, (openraft::Vote::new(0, id), None, true, vec![1, 2, 3]));
        let a = |id, gated| (id, (heard, Some(9), gated, vec![1, 2, 3]));
        let asked = [2, 3, 4];
        let log = [a(2, false), fresh(3)];
        assert_eq!(silent(asked.iter(), &log, true), set([3, 4]));
        assert_eq!(silent([2].iter(), &log, true), set([]));
        assert_eq!(silent(asked.iter(), &[fresh(2), fresh(3)], false), set([4]));
        assert_eq!(silent(asked.iter(), &[], false), set(asked));
        // (two emptied, one of them cleared since: its log is no word for the other's floor)
        assert_eq!(silent([2].iter(), &[a(2, true)], true), set([2]));
        // (the one that said there is a log misses a round: the emptied one is waited for still)
        assert_eq!(silent(asked.iter(), &[fresh(3)], true), set(asked));
    }

    /// Why (mutants): an operator is told of a config that names other voters only when one does:
    /// not for the voters of a log that has moved on, nor for a node its list alone names.
    #[test]
    fn a_config_that_names_other_voters_is_told_of_and_a_log_that_does_is_not() {
        let (led, own) = (
            openraft::Vote::new_committed(1, 2),
            openraft::Vote::new(1, 2),
        );
        let (first, other) = (set([1, 2, 3]), vec![1, 2]);
        let told = |vote, last, voters: &[u64], beyond: &BTreeSet<u64>| {
            differs(&[(2, (vote, last, true, voters.to_vec()))], beyond, &first)
        };
        for last in [None, Some(0)] {
            assert!(told(own, last, &other, &NONE), "{last:?}");
            assert!(!told(own, last, &[1, 2, 3], &NONE), "{last:?}");
            assert!(!told(own, last, &other, &set([2])), "a listed node");
            assert!(!told(led, last, &other, &NONE), "a leader's word");
        }
        assert!(
            !told(own, Some(1), &other, &NONE),
            "a log past its first entry"
        );
    }

    /// Why (mutants): a peer knows of a log by a committed vote or an entry past the first,
    /// either alone, and a gated one's word counts for neither: taken for one that knows, it
    /// has its own config's voters asked.
    #[test]
    fn a_peer_knows_of_a_log_by_its_vote_or_an_entry_past_the_first() {
        let (led, own) = (
            openraft::Vote::new_committed(1, 2),
            openraft::Vote::new(1, 2),
        );
        for (vote, last, want) in [
            (own, None, false),
            (own, Some(0), false),
            (own, Some(1), true),
            (led, None, true),
            (led, Some(0), true),
        ] {
            assert_eq!(knows(&(vote, last, false, vec![])), want, "{vote} {last:?}");
            assert!(
                !knows(&(vote, last, true, vec![])),
                "gated: {vote} {last:?}"
            );
        }
    }

    /// Why (second review): `--replace 3 --with 4` with 3 a learner (a typo for a voter)
    /// promoted 4, demoted nothing and was answered done: four voters, the dead one counting.
    /// A replacement of a node that is no voter is refused while its promotion is to do; and
    /// the fewest voters a demotion may leave is counted of the membership's nodes, not of
    /// this node's config (a cluster grown by lists from two nodes to five).
    #[test]
    fn a_replacement_of_no_voter_is_refused_and_the_least_voters_are_the_membership_s() {
        paused(async {
            let c = Cluster::start_with(5, vec![1, 2, 3]).await;
            c.learners().await;
            let typo = VoterChange::Replace { dead: 4, with: 5 };
            let r = change(&c, 1, typo).await;
            assert!(r.as_ref().is_err_and(|e| e.contains("no voter")), "{r:?}");
            roles_become(&c, 1, (set([1, 2, 3]), set([4, 5]))).await;
            let mut small = Cluster::start_with(2, vec![1, 2]).await;
            small.n = 4;
            small
                .planes
                .extend((0..2).map(|_| Arc::new(Plane::default())));
            small.open(3).await;
            small.open(4).await;
            small.learners().await;
            small.settled().await;
            assert_eq!(change(&small, 1, VoterChange::Promote(3)).await, Ok(()));
            let r = change(&small, 1, VoterChange::Demote(1)).await;
            assert!(
                r.as_ref().is_err_and(|e| e.contains("leave 2 voters")),
                "{r:?}"
            );
        });
    }

    /// Why (second review): a promotion of a learner that is down waited for its replication as
    /// long as the operator's request may take, and the request timed out ("deadline has
    /// elapsed") before the refusal the runbook promises. It is refused in time.
    #[test]
    fn a_promotion_of_a_learner_that_is_down_is_refused_in_time() {
        paused(async {
            let c = Cluster::start_with(5, vec![1, 2, 3]).await;
            c.learners().await;
            c.stop(5).await;
            c.commit(1, &acme()[0]).await.unwrap();
            let lease = leader0_node::node::control_election_ms().1;
            tokio::time::sleep(Duration::from_millis(2 * lease)).await;
            let r = c.node(2).unwrap().change(VoterChange::Promote(5)).await;
            assert!(
                matches!(&r, Ok(Err(e)) if e.contains("does not hold")),
                "{r:?}"
            );
        });
    }

    /// Why (second review): a voter whose rejoin stopped after its demotion (its machine gone
    /// for good) was an ordinary learner to the operator, kept for good by `reconcile`, and
    /// promoted again by any machine later started under its id. The answer names it as
    /// rejoining; a demotion gives the rejoin up, and the list then takes it out.
    #[test]
    fn a_voter_whose_rejoin_stopped_is_named_and_a_demotion_gives_it_up() {
        paused(async {
            let c = Cluster::start_with(5, vec![1, 2, 3]).await;
            c.learners().await;
            c.commit(1, &acme()[0]).await.unwrap();
            let leader = c.node(1).unwrap().leader().unwrap();
            let voter = (1..=3).find(|&v| v != leader).unwrap();
            let n = c.node(leader).unwrap();
            let mark = ChangeMembers::SetNodes(BTreeMap::from([(voter, Some(true))]));
            n.raft.change_membership(mark, true).await.unwrap();
            let demote = ChangeMembers::RemoveVoters(BTreeSet::from([voter]));
            n.raft.change_membership(demote, true).await.unwrap();
            c.stop(voter).await;
            assert_eq!(n.members().rejoining, vec![voter]);
            assert_eq!(change(&c, leader, VoterChange::Promote(4)).await, Ok(()));
            assert_eq!(change(&c, leader, VoterChange::Demote(voter)).await, Ok(()));
            assert!(n.members().rejoining.is_empty());
            let list: BTreeSet<u64> = (1..=5).filter(|&id| id != voter).collect();
            c.reconcile(&list).await;
            assert!(!n.members().learners.contains(&voter));
        });
    }

    /// Why (review): two demotions asked at once of four voters each saw four, and
    /// each left three: both were made, two voters of five. The leader makes one change of
    /// the voters at a time, each checked against the membership as it is then.
    #[test]
    fn two_demotions_asked_at_once_leave_no_fewer_than_three_voters() {
        paused(async {
            let c = Cluster::start_with(5, vec![1, 2, 3]).await;
            c.learners().await;
            assert_eq!(change(&c, 1, VoterChange::Promote(4)).await, Ok(()));
            let leader = c.node(1).unwrap().leader().unwrap();
            let ours: Vec<u64> = (1..=4).filter(|&v| v != leader).take(2).collect();
            let n = c.node(leader).unwrap();
            let (a, b) = tokio::join!(
                n.change(VoterChange::Demote(ours[0])),
                n.change(VoterChange::Demote(ours[1])),
            );
            let done = [a.unwrap(), b.unwrap()];
            assert_eq!(done.iter().filter(|r| r.is_ok()).count(), 1, "{done:?}");
            assert_eq!(n.members().voters.len(), 3);
        });
    }

    /// Why (review): a rejoin read the node a voter, then waited for it to hold the log;
    /// an operator's demotion meanwhile (the rejoin given up) was undone by the rejoin's
    /// promotion: a voter the operator took out, four voters. The leader's rejoin and an
    /// operator's change are made one at a time, and the rejoin reads the node's role under it.
    #[test]
    fn a_demotion_during_a_rejoin_is_not_undone_by_it() {
        paused(async {
            let c = Cluster::start_with(5, vec![1, 2, 3]).await;
            c.learners().await;
            c.commit(1, &acme()[0]).await.unwrap();
            let leader = c.node(1).unwrap().leader().unwrap();
            let voter = (1..=3).find(|&v| v != leader).unwrap();
            let n = c.node(leader).unwrap();
            // (as a rejoin left it: marked, demoted; the node down, so the next rejoin waits)
            let mark = ChangeMembers::SetNodes(BTreeMap::from([(voter, Some(true))]));
            n.raft.change_membership(mark, true).await.unwrap();
            let demote = ChangeMembers::RemoveVoters(BTreeSet::from([voter]));
            n.raft.change_membership(demote, true).await.unwrap();
            c.stop(voter).await;
            assert_eq!(change(&c, leader, VoterChange::Promote(4)).await, Ok(()));
            let rejoin = tokio::spawn({
                let n = n.clone();
                async move { n.rejoin_local(voter).await }
            });
            tokio::time::sleep(Duration::from_millis(100)).await;
            let given_up = tokio::spawn({
                let n = n.clone();
                async move { n.change(VoterChange::Demote(voter)).await }
            });
            tokio::time::sleep(Duration::from_millis(500)).await;
            c.open(voter).await;
            let _ = rejoin.await.unwrap();
            let _ = given_up.await.unwrap();
            let m = n.members();
            assert!(!m.voters.contains(&voter), "{m:?}");
            assert!(m.rejoining.is_empty(), "{m:?}");
        });
    }

    /// Why (review): a first start's probe took the voters a pristine peer named into
    /// the nodes it asks: a peer's typo (`[1, 2, 4]`) left a node waiting for node 4, which is
    /// none, until it was itself restarted. Only a peer that heard from a leader names voters
    /// to ask.
    #[test]
    fn a_typo_in_a_peer_s_first_voters_holds_no_first_start_once_mended() {
        paused(async {
            let mut c = Cluster {
                listed: Arc::new(Mutex::new(Some(vec![]))),
                holds: Default::default(),
                n: 3,
                voters: vec![1, 2, 3],
                net: Arc::default(),
                dir: tempfile::tempdir().unwrap(),
                planes: (0..3).map(|_| Arc::new(Plane::default())).collect(),
            };
            c.open(1).await;
            c.open(2).await;
            c.voters = vec![1, 2, 4];
            c.open(3).await;
            tokio::time::sleep(Duration::from_secs(5)).await;
            c.stop(3).await;
            c.voters = vec![1, 2, 3];
            c.open(3).await;
            c.settled().await;
            c.commit(1, &acme()[0]).await.unwrap();
        });
    }

    /// Why (review): `leader0-node voters --promote` through a node that does not lead
    /// printed that node's voters, which had not applied the change yet. A change answers the
    /// leader's voters once the log holds it.
    #[test]
    fn a_change_answers_the_leader_s_voters_after_it() {
        paused(async {
            let c = Cluster::start_with(5, vec![1, 2, 3]).await;
            c.learners().await;
            let leader = c.node(1).unwrap().leader().unwrap();
            let follower = (1..=5).find(|&id| id != leader).unwrap();
            let m = c
                .node(follower)
                .unwrap()
                .change(VoterChange::Promote(4))
                .await;
            let m = m.unwrap().unwrap();
            assert_eq!(m.voters, vec![1, 2, 3, 4]);
            assert_eq!(m.leader, Some(leader));
        });
    }

    /// Why: the leader makes one change of the membership at a time (`changing`): while one
    /// holds it, a rejoin and an operator's change say they did nothing (asked again, of
    /// whoever leads then) and `reconcile` makes none.
    #[test]
    fn a_change_while_another_is_under_way_does_nothing_and_is_asked_again() {
        paused(async {
            let c = Cluster::start_with(5, vec![1, 2, 3]).await;
            c.learners().await;
            let leader = c.node(1).unwrap().leader().unwrap();
            let n = c.node(leader).unwrap();
            {
                let _held = n.changing.lock().await;
                assert_eq!(n.change_local(VoterChange::Promote(4)).await.unwrap(), None);
                let voter = (1..=3).find(|&v| v != leader).unwrap();
                assert_eq!(n.rejoin_local(voter).await.unwrap(), None);
                n.reconcile(&set([1, 2, 3, 4]), true).await.unwrap();
            }
            assert_eq!(roles(&c, leader), (set([1, 2, 3]), set([4, 5])));
        });
    }

    /// Two commands to begin with: a tenant and its key, or in Core two lists of a node.
    fn acme() -> [Command; 2] {
        let second = Command::IssueKey {
            tenant: "acme".into(),
            key: "k1".into(),
            digest: [6; 32],
            read: true,
            write: true,
            expires_ms: None,
        };
        [probe::command("acme"), second]
    }

    /// Why: a node that missed more than the log still holds must get the state itself, and
    /// a cluster stopped whole must come back from its snapshots and logs with everything
    /// that was answered. This is also what keeps the log's file from growing for ever.
    #[test]
    fn a_node_far_behind_gets_a_snapshot_and_a_restart_recovers_it() {
        paused(async {
            let cluster = Cluster::start(3).await;
            let mut reference = State::default();
            cluster.stop(3).await;
            let class = |n: u64| Class {
                retention_ms: Some(n),
                ..Default::default()
            };
            let busy = (0..40).map(|n| Command::SetClass {
                tenant: "acme".into(),
                class: class(n),
            });
            for c in acme().into_iter().chain(busy) {
                assert_eq!(
                    cluster.commit(1, &c).await,
                    reference.apply(&c).map_err(String::from)
                );
            }
            // (the purge waits for the replication to the node stopped to let the log go)
            let purged = cluster.node(1).unwrap().raft.wait(Some(PATIENCE));
            let purged = purged.metrics(|m| m.purged.is_some(), "a purge").await;
            purged.expect("nothing was purged after 42 entries");
            cluster.open(3).await;
            assert_eq!(*cluster.confirmed(3).await, reference);
            assert!(
                cluster.node(3).unwrap().applied.lock().snapshot.is_some(),
                "node 3 caught up without a snapshot"
            );
            for id in 1..=3 {
                cluster.stop(id).await;
            }
            cluster.mend().await;
            let refused = cluster.commit(2, &acme()[0]).await;
            assert_eq!(
                refused,
                Err("the tenant exists".to_string()),
                "the tenant was lost in the restart"
            );
            for id in 1..=3 {
                assert_eq!(*cluster.confirmed(id).await, reference, "node {id}");
            }
            // a node that was stopped answers nothing, and says so
            let stopped = cluster.node(1).unwrap();
            cluster.stop(1).await;
            assert!(stopped.propose(acme()[0].clone()).await.is_err());
            assert!(stopped.confirm().await.is_err());
            // (nor does it name the leader it knew: its part in the log is over)
            assert_eq!(stopped.leader(), None);
        });
    }

    /// Why: a node that missed more than the log holds can only catch up by the state
    /// itself, sent in one message. The largest state there can be must fit that message,
    /// or the node never catches up and every try drops the connection its replication
    /// shares; and bytes that are no state must be refused as a message, not handed to the
    /// library as a snapshot it fails on for good.
    #[test]
    fn a_full_state_reaches_a_node_far_behind_in_one_message() {
        paused(async {
            let mut state = State::default();
            for n in 0..200_000 {
                let id = format!("{n:032}");
                if state.apply(&Command::CreateTenant { id }).is_err() {
                    break;
                }
            }
            let cluster = Cluster::start(1).await;
            let net = cluster.net.clone();
            // (node 2, the leader its messages name, is no more than an entry of the test's wire,
            // which answers only between nodes that run)
            let stand_in = cluster.node(1).unwrap();
            net.nodes.lock().insert(2, stand_in);
            let mut leader = Peer {
                to: 1,
                wire: Arc::new(Link(2, net)),
            };
            let (vote, option) = (
                openraft::Vote::new_committed(7, 2),
                RPCOption::new(Duration::from_secs(5)),
            );
            let meta = SnapshotMetaOf::<Types> {
                last_log_id: Some(openraft::testing::log_id::<Types>(7, 2, 90_000)),
                last_membership: Default::default(),
            };
            let closed = std::future::pending::<ReplicationClosed>;
            let junk = Snapshot {
                meta: meta.clone(),
                snapshot: b"junk".to_vec(),
            };
            let refused = leader.full_snapshot(vote, junk, closed(), option.clone());
            assert!(refused.await.is_err(), "junk was taken for a state");
            let snapshot = Snapshot {
                meta,
                snapshot: state.encode(),
            };
            let sent = leader.full_snapshot(vote, snapshot, closed(), option);
            sent.await.expect("the state did not reach the node");
            let node = cluster.node(1).unwrap();
            node.raft
                .wait(Some(PATIENCE))
                .applied_index_at_least(Some(90_000), "the snapshot")
                .await
                .unwrap();
            assert_eq!(*node.applied.lock().state, state);
            node.shutdown().await;
        });
    }

    /// Why: a revoked key must stop everywhere within the lease (the KeyLease model in crates/models/src/control.rs).
    /// Why: a follower forwards a command to the leader, which answers once it is committed.
    /// A commit slower than the peers' own timeout (a loaded control disk) must still be
    /// answered: a forward waits `PATIENCE` (`Wire::send`'s `within`), not the peer timeout
    /// (CI: "rpc timeout after 500ms" for every command through a follower).
    #[test]
    fn a_command_forwarded_waits_past_the_peer_timeout() {
        paused(async {
            let cluster = Cluster::start(3).await;
            assert_eq!(cluster.commit(1, &acme()[0]).await, Ok(()));
            let leader = cluster.node(1).unwrap().leader().unwrap();
            let follower = leader % 3 + 1;
            cluster.net.peer_timeout_ms.store(500, Ordering::Relaxed);
            *cluster.net.late.lock() = (follower, 1_500);
            let node = cluster.node(follower).unwrap();
            let answer = node.propose(acme()[1].clone()).await;
            *cluster.net.late.lock() = (0, 0);
            assert_eq!(answer.map_err(|e| e.to_string()), Ok(Ok(())));
        });
    }

    /// Why: the library gives each of its messages a deadline (a vote the election timeout's
    /// low end, an append the heartbeat), and a vote is answered only once its voter has
    /// committed it: a voter's answer slower than the peers' own timeout is still one the
    /// election may count. Sent with the peers' timeout instead (500 ms in the cluster
    /// tests), every vote of a loaded runner's disk was cut short, and no node of five led a
    /// term in 30 s (CI's audit test, its gauges: no term led, none rejoining). And the wire's
    /// deadline, not the library's, must end a call that heard nothing: only then does the
    /// wire drop a stalled link (`peer_raw_within`, whose deadline is `within` and the bytes'
    /// time on top), which a call the library dropped first never did, and a black-holed
    /// peer stayed unreachable to the control plane.
    #[test]
    fn a_message_of_the_library_ends_at_the_wire_s_deadline_within_the_library_s() {
        /// A wire that hears nothing: it fails a call at its own deadline (`within` and a
        /// millisecond, as `rpc::deadline` adds the bytes' time), and then drops its link.
        struct Silent(Arc<Mutex<Vec<Option<Duration>>>>, Arc<AtomicU64>);
        impl Wire for Silent {
            fn send(
                &self,
                _: u64,
                _: Bytes,
                within: Option<Duration>,
            ) -> BoxFuture<'static, anyhow::Result<Bytes>> {
                self.0.lock().push(within);
                let dropped = self.1.clone();
                Box::pin(async move {
                    let within = within.context("no deadline")?;
                    tokio::time::sleep(within + Duration::from_millis(1)).await;
                    dropped.fetch_add(1, Ordering::Relaxed);
                    anyhow::bail!("nothing heard: the link is dropped")
                })
            }
        }
        paused(async {
            let (seen, dropped) = (Arc::new(Mutex::new(vec![])), Arc::new(AtomicU64::new(0)));
            let peer = Peer {
                to: 2,
                wire: Arc::new(Silent(seen.clone(), dropped.clone())),
            };
            let vote = RPCOption::new(Duration::from_millis(1000));
            assert!(peer.call::<()>(Bytes::new(), vote).await.is_err());
            assert_eq!(*seen.lock(), [Some(Duration::from_millis(750))]);
            assert_eq!(
                dropped.load(Ordering::Relaxed),
                1,
                "the link was not dropped"
            );
        });
    }

    /// Why: commits of the log and the vote can be under way at once (a vote's, and an
    /// append's queued behind it in `state.redb`): the first to end must not make the other
    /// look done, or `diagnosis` says no commit is waited for while one still is.
    #[test]
    fn a_commit_still_under_way_is_said_when_another_ends() {
        let c = Arc::new(Commits::default());
        assert_eq!(c.since(), None);
        let first = c.start();
        let since = c.since();
        std::thread::sleep(Duration::from_millis(5));
        let second = c.start();
        assert_eq!(c.since(), since, "the oldest under way");
        // (and its age is the second's, not the first's: commits that overlap in a chain, a
        // busy disk's, do not read as one wait from the chain's first)
        std::thread::sleep(Duration::from_millis(5));
        let third = c.start();
        drop(first);
        let left = c.since().expect("the second is still under way");
        assert!(left > since.unwrap(), "the first's start, which ended");
        drop(second);
        assert!(c.since().unwrap() > left, "the third's start");
        drop(third);
        assert_eq!(c.since(), None);
    }

    /// Why: the library waits for a commit (a vote's, an entry's) before it does anything else,
    /// the timer of its next election too, and a voter answers once its vote is on disk. So
    /// while a voter's disk stalls, an election that needs it does not end: the voter says the
    /// commit it waits for, and the candidate does not lead (CI's audit test's
    /// third dump, on a loaded runner: five nodes so for the test's 30 s). Once the disk is
    /// back, the candidate leads. (The leader is stopped, and the voter stands for no election
    /// of its own: only the candidate's election can end.)
    #[test]
    fn an_election_waits_out_a_stalled_disk_and_then_ends() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let n = 3;
            let c = Cluster {
                listed: Arc::new(Mutex::new(Some(vec![]))),
                holds: Default::default(),
                n,
                voters: (1..=n).collect(),
                net: Arc::default(),
                dir: tempfile::tempdir().unwrap(),
                planes: (0..n).map(|_| Arc::new(Plane::default())).collect(),
            };
            let disks: Vec<_> = (0..n)
                .map(|_| Arc::new(std::sync::Mutex::new(())))
                .collect();
            for id in 1..=n {
                let cfg = Config {
                    id,
                    dir: c.dir.path().join(id.to_string()),
                    voters: (1..=n).collect(),
                    hold_commit: Some(disks[id as usize - 1].clone()),
                    ..Default::default()
                };
                let wire = Arc::new(Link(id, c.net.clone()));
                let node = Consensus::open(cfg, wire, c.planes[id as usize - 1].clone());
                let node = node.await.unwrap();
                c.net.nodes.lock().insert(id, node);
            }
            let leads = |id: u64| c.node(id).is_some_and(|n| n.leader() == Some(id));
            let t = crate::clock::now();
            let leader = loop {
                if let Some(l) = (1..=n).find(|&i| leads(i)) {
                    break l;
                }
                assert!(
                    crate::clock::elapsed(t) < Duration::from_secs(30),
                    "no leader"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            };
            // (every node holds the membership and an entry committed: either can stand)
            let formed = |i: u64| {
                let d = c.node(i).unwrap().diagnosis();
                d.contains("voters [1, 2, 3]") && d.contains("committed Some(")
            };
            while !(1..=n).all(formed) {
                assert!(
                    crate::clock::elapsed(t) < Duration::from_secs(30),
                    "not formed"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let others: Vec<u64> = (1..=n).filter(|&i| i != leader).collect();
            let (cand, voter) = (others[0], others[1]);
            c.node(voter).unwrap().raft.runtime_config().elect(false);
            c.stop(leader).await;
            // the voter's disk stalls, and the candidate stands until the voter granted it its
            // vote, which the voter waits to commit
            let disk = disks[voter as usize - 1].clone();
            let (go, wait) = std::sync::mpsc::channel::<()>();
            let (held, holding) = std::sync::mpsc::channel();
            let stall = std::thread::spawn(move || {
                let _g = disk.lock().unwrap();
                held.send(()).unwrap();
                let _ = wait.recv();
            });
            holding.recv().unwrap();
            let said = || [cand, voter].map(|i| c.node(i).unwrap().diagnosis());
            c.node(cand)
                .unwrap()
                .raft
                .trigger()
                .elect(false)
                .await
                .unwrap();
            let t = crate::clock::now();
            while !said()[1].contains("committing Some(") {
                assert!(
                    crate::clock::elapsed(t) < Duration::from_secs(30),
                    "{:#?}",
                    said()
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let t = crate::clock::now();
            while crate::clock::elapsed(t) < Duration::from_secs(2) {
                assert!(
                    !leads(cand),
                    "it leads while its voter's disk stalls: {:#?}",
                    said()
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            go.send(()).unwrap();
            stall.join().unwrap();
            let t = crate::clock::now();
            while !leads(cand) {
                assert!(
                    crate::clock::elapsed(t) < Duration::from_secs(30),
                    "{:#?}",
                    said()
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });
    }

    /// Why: a vote is committed (an fsync) by its candidate and by each voter before it is
    /// answered, so an election takes two commits at least. With the leader stopped and every
    /// commit of the others 400 ms (a loaded control disk), a leader must still be elected
    /// within the default timing (`Config::default`, the node's `control_election_ms`). (CI's
    /// audit test: "no leader" for 20 s after the leader was cut. With the library's 250 to
    /// 500 ms elections, every candidacy ended before its votes were back: no leader in 30 s;
    /// at 200 ms a commit, one in 1.6 s.)
    #[test]
    fn a_leader_is_elected_while_every_commit_is_slower_than_the_election_timeout() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let c = Cluster::start(3).await;
            assert_eq!(c.commit(1, &acme()[0]).await, Ok(()));
            let leader = c.node(1).unwrap().leader().unwrap();
            let disks: Vec<_> = (0..3)
                .map(|_| Arc::new(std::sync::Mutex::new(())))
                .collect();
            let others: Vec<u64> = (1..=3).filter(|&i| i != leader).collect();
            let t0 = crate::clock::now();
            for &id in &others {
                c.stop(id).await;
                // (its database is let go once the library's tasks holding it have ended)
                let node = loop {
                    let cfg = Config {
                        id,
                        dir: c.dir.path().join(id.to_string()),
                        voters: vec![1, 2, 3],
                        hold_commit: Some(disks[id as usize - 1].clone()),
                        ..Default::default()
                    };
                    let wire = Arc::new(Link(id, c.net.clone()));
                    match Consensus::open(cfg, wire, c.planes[id as usize - 1].clone()).await {
                        Ok(n) => break n,
                        Err(e) => {
                            assert!(crate::clock::elapsed(t0) < Duration::from_secs(5), "{e:#}")
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                };
                c.net.nodes.lock().insert(id, node);
            }
            c.net.peer_timeout_ms.store(500, Ordering::Relaxed);
            c.stop(leader).await;
            let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
            // each disk of the two held 400 ms of every 401: a commit waits up to 400 ms
            let slow: Vec<_> = (others.iter())
                .map(|&id| {
                    let (d, s) = (disks[id as usize - 1].clone(), stop.clone());
                    std::thread::spawn(move || {
                        while !s.load(Ordering::Relaxed) {
                            let g = d.lock().unwrap();
                            std::thread::sleep(Duration::from_millis(400));
                            drop(g);
                            std::thread::sleep(Duration::from_millis(1));
                        }
                    })
                })
                .collect();
            let t = crate::clock::now();
            let mut led = None;
            while crate::clock::elapsed(t) < Duration::from_secs(30) {
                led = others
                    .iter()
                    .find(|&&i| c.node(i).unwrap().leader() == Some(i))
                    .copied();
                if led.is_some() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            stop.store(true, Ordering::Relaxed);
            slow.into_iter().for_each(|t| t.join().unwrap());
            assert!(led.is_some(), "no leader in {:?}", crate::clock::elapsed(t));
        });
    }

    /// A node cut off cannot learn of the revocation, so it must stop taking keys by itself,
    /// a lease after it last asked; a leader that was deposed without knowing must not be
    /// able to tell anyone, itself included, that its copy is current.
    #[test]
    fn a_node_cut_off_stops_taking_keys_and_a_deposed_leader_cannot_confirm() {
        paused(async {
            let cluster = Cluster::start(3).await;
            for c in acme() {
                assert_eq!(cluster.commit(2, &c).await, Ok(()));
            }
            let key = Presented::parse("pk_acme_k1_s", |_| [6; 32]).unwrap();
            let leader = cluster.node(1).unwrap().leader().unwrap();
            let lone = if leader == 3 { 2 } else { 3 };
            let (node, plane) = (
                cluster.node(lone).unwrap(),
                &cluster.planes[lone as usize - 1],
            );
            assert!(
                plane.scope(&key, 0).is_none(),
                "a key was taken on a copy never confirmed"
            );
            let (lease, ms) = (Duration::from_millis(LEASE_MS), Duration::from_millis(1));
            // the leader's answer is 3 s on its way: it says what was committed when it was
            // given, so the lease runs from the question, not from the answer or its
            // application (the KeyLease model, FromAsk; MC_lease_from_apply is the other)
            *cluster.net.late.lock() = (lone, 3_000);
            let asked = crate::clock::tokio_now();
            node.confirm().await.unwrap();
            let applied = crate::clock::tokio_now();
            *cluster.net.late.lock() = (0, 0);
            assert!(
                applied - asked >= Duration::from_secs(3),
                "the answer was not late"
            );
            assert!(plane.scope_at(&key, asked + lease - ms, 0).is_some());
            assert!(
                plane.scope_at(&key, asked + lease, 0).is_none(),
                "the lease was counted from the answer, not from the question"
            );
            // cut off: it cannot confirm, and its lease ends where it would have anyway
            (1..=3)
                .filter(|&other| other != lone)
                .for_each(|other| cluster.cut(lone, other));
            assert!(node.confirm().await.is_err());
            assert!(plane.scope_at(&key, asked + lease - ms, 0).is_some());
            assert!(
                plane.scope_at(&key, asked + lease, 0).is_none(),
                "the lease outlived the question"
            );
            // the others revoke the key; it is taken nowhere once the cut node asks again
            let revoke = Command::RevokeKey {
                tenant: "acme".into(),
                key: "k1".into(),
            };
            assert_eq!(cluster.commit(leader, &revoke).await, Ok(()));
            assert!(node.confirm().await.is_err());
            cluster.mend().await;
            cluster.confirmed(lone).await;
            assert!(
                plane.scope(&key, now_ms()).is_none(),
                "a revoked key was taken after a confirmation"
            );
            // the leader alone: the others elect one of them, and the old one can confirm
            // nothing, though it may still think it leads
            let leader = cluster.node(lone).unwrap().leader().unwrap();
            let old = cluster.node(leader).unwrap();
            let others: Vec<u64> = (1..=3).filter(|&other| other != leader).collect();
            // (the term a node leads in: the leader's alone, the one its audit drain counts)
            let led = |id: u64| cluster.node(id).unwrap().led_term();
            let term = led(leader).expect("the leader leads a term");
            assert!(others.iter().all(|&o| led(o).is_none()), "a follower leads");
            others.iter().for_each(|&other| cluster.cut(leader, other));
            let new = cluster.node(others[0]).unwrap();
            while new.leader().is_none_or(|l| l == leader) {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let next = new.leader().unwrap();
            assert!(led(next) > Some(term), "the new leader leads a later term");
            let follower = others.iter().find(|&&o| o != next).unwrap();
            assert_eq!(led(*follower), None, "a follower leads");
            let second = Command::IssueKey {
                tenant: "acme".into(),
                key: "k2".into(),
                digest: [6; 32],
                read: true,
                write: true,
                expires_ms: None,
            };
            assert_eq!(
                cluster.commit(others[1], &second).await,
                Ok(()),
                "another key, issued"
            );
            assert!(
                old.confirm().await.is_err(),
                "a deposed leader confirmed its copy"
            );
            assert!(old.propose(revoke.clone()).await.is_err());
            let stale = cluster.planes[leader as usize - 1].state();
            assert!(
                stale.scope("acme", "k2", &[6; 32], 0).is_none(),
                "it took what it could not have learnt"
            );
            cluster.mend().await;
            assert!(
                cluster
                    .confirmed(leader)
                    .await
                    .scope("acme", "k2", &[6; 32], 0)
                    .is_some()
            );
        });
    }

    proptest! {
        #![proptest_config(ProptestConfig { cases: 64, ..ProptestConfig::default() })]

        /// Why: `receive` is given whatever arrived on a peer's connection. Bytes that are not
        /// a message of this version must be an error for that peer, never a panic of the
        /// node, and never taken for a message.
        #[test]
        fn bytes_that_are_no_message_are_an_error(junk in prop::collection::vec(any::<u8>(), 0..200), version in (0u8..).prop_filter("another version", |v| *v != WIRE)) {
            paused(async {
                let cluster = Cluster::start(1).await;
                let node = cluster.node(1).unwrap();
                assert!(node.receive(2, junk.clone().into()).await.is_err());
                assert!(node.receive(2, [&[WIRE][..], &junk].concat().into()).await.is_err());
                let mut other = encode(&Msg::ReadIndex).to_vec();
                assert!(node.receive(2, other.clone().into()).await.is_ok());
                other[0] = version;
                assert!(node.receive(2, other.into()).await.is_err(), "another version's message was taken");
                node.shutdown().await;
            });
        }
    }

    /// Why: the library's own statement of what it needs from a log store and a state machine
    /// (what is read back after a write, a truncation, a purge, a snapshot), run on these.
    #[test]
    fn the_library_s_storage_suite_passes_on_this_log_and_state_machine() {
        struct Stores;
        impl openraft::testing::log::StoreBuilder<Types, Log, Machine, tempfile::TempDir> for Stores {
            async fn build(
                &self,
            ) -> Result<(tempfile::TempDir, Log, Machine), openraft::StorageError<Types>>
            {
                let dir = tempfile::tempdir().unwrap();
                let db = open_db(dir.path()).unwrap();
                let (log, machine) = (Log::open(db.clone()).unwrap(), Machine::open(db).unwrap());
                Ok((dir, log, machine))
            }
        }
        paused(async {
            openraft::testing::log::Suite::test_all(Stores)
                .await
                .unwrap()
        });
        assert_eq!(acme()[0].to_string(), r#"CreateTenant { id: "acme" }"#);
    }
}
