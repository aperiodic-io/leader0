//! A node of a cell without its sockets, clock and threads: Raft, the log, the table, and the
//! requests that wait. The node (`node`) and the simulator (`model_cell`) run this same code.
//!
//! One round: `begin` puts every op that came since the last one in the log as one entry, and
//! says what to send and whom to answer; then `hand` gives the disk what the round has to keep. A later
//! round says what may be sent only once that is on disk (`told`), and meanwhile the loop goes on, a
//! leader's too: its rules are crates/models/src/cell_sync.rs's. A group forms while
//! those before it sync.
//!
//! The rules are crates/models/src/cell_log.rs's; where each is kept is said here.
use crate::archive::Sealed;
use crate::dedup::{self, Keys};
use crate::old::Old;
use crate::op::{self, Kind, u64_at};
use crate::peer::{Peer, SPEAKS, Said, Shows};
use crate::read::Damaged;
use crate::seg::{self, Index, Segs, SnapHead};
use crate::share::{Count, Shares, Tail};
use crate::table::{Chunk, Done, Keep, LOGS_MAX, Limits, Rec, Table};
use crate::wal::{READ, Store, Wal};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use leader0_export::recovery::Recovery;
use protobuf::Message as _;
use raft::eraftpb::{ConfChangeSingle, ConfChangeType, ConfChangeV2, ConfState, Entry, EntryType};
use raft::eraftpb::{HardState, Message, MessageType};
use raft::{RawNode, Ready, SnapshotStatus, StateRole};
use rustc_hash::{FxHashMap, FxHashSet};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fs::File;
use std::io::ErrorKind;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

/// Ops go in one entry up to this many bytes, or one op of more.
const GROUP: usize = 1 << 20;
/// What one round puts in the log, and what it applies, as `wal::READ` counts, but for one entry of more:
/// the rest is for the next one. Between two rounds a node hears its peers, and is heard.
pub const ROUND: u64 = 4 << 20;
/// And how many a node has with its leader, itself or not, that it has not seen applied: what it says to
/// the leader waits behind them (rule `window` of `CellFailover`).
const GIVEN: u64 = 4 << 20;
/// Ticks that a peer may be away before its disk counts as one without room.
const AWAY: usize = 100;
/// Ticks without a word of the leader before a node asks to lead: this many to twice as many.
pub const ELECTION_TICKS: usize = 15;
/// Ticks that a node which started waits for one that is away, with the third there. Then it goes on
/// without (rule `goes_on` of `CellRewind`): with a node gone the cell would stand still.
pub const ALONE: usize = 1000;
/// What a node makes a tick of.
pub const TICK_MS: u64 = 10;
/// For how many ms after this node asked how far the log is committed, and was answered for a
/// majority, it shows what it has (rule `lease` of `CellLease`, crates/models/src/cell_lease.rs).
/// Longer than an election with a silent leader takes; a token that is taken back may be seen on a
/// node that is cut off for so long, by a clock that may be 1% slow. A delete is answered only once
/// no node shows the stream (`SILENT`, `Node::answer_deletes`).
pub const LEASE: u64 = 3000;
/// A member that the leader heard nothing of for longer than this (ms) shows no reader what it has: its
/// lease is over, by a clock a little slower than the leader's too (rule `lease_over` of `CellDeleteAck`).
pub const SILENT: u64 = LEASE + LEASE / 10;

/// What a leader heard a member say it may show (`Shows`), when (`mono`), and in which term.
#[derive(Clone, Copy, Debug, Default)]
struct Heard {
    done: u64,
    at: u64,
    from: u64,
    seen: u64,
    run: u64,
    term: u64,
}

impl From<Shows> for Heard {
    fn from(s: Shows) -> Heard {
        let Shows {
            done,
            from,
            seen,
            run,
            ..
        } = s;
        Heard {
            done,
            from,
            seen,
            run,
            ..Heard::default()
        }
    }
}

/// A member's question that a leader heard: of which run, its number, what the leader had committed
/// then, and when (`mono`).
#[derive(Clone, Copy, Debug)]
struct Asked {
    run: u64,
    seq: u64,
    commit: u64,
    at: u64,
}
/// What streams keep is written again for a checkpoint or a delete (`Core::frees`) no more often than this,
/// and for no more than so many bytes a second.
const FREED_MS: u64 = if cfg!(test) { 100 } else { 60_000 };
const FREED_BYTES: u64 = 16 << 20;
/// Ticks of its leader's silence before a node takes it for dead, if it was never wrong in that.
pub const PATIENCE: usize = 4;
/// And at most: more than Raft's timer waits at first (rule `cap`).
const MOST_PATIENCE: usize = 2 * ELECTION_TICKS;
/// How long a leader leaves out a peer's answer that its log lost what it had said it has
/// (`Core::keeps_match`): a heartbeat goes at each tick, and ends it (`Short`) by then.
const KEEPS_MATCH: usize = ELECTION_TICKS / 3;
/// And this many ticks after such a mistake, it waits one tick less again, and so on (rule `forgets`:
/// sooner, and a leader that is slow at intervals is replaced each time).
const CALM: usize = 1000;
/// No segment ends for its age sooner (ms), however short the cell's age is.
const LEAST_AGE: u64 = 1000;

/// Ticks till a segment's files that found no room are tried again.
const CROWDED: usize = 1000;
/// A leader puts nothing in the log while so many of its rounds are under way to its disk, or so many
/// bytes: what comes meanwhile is one group.
const UNDER_WAY: u64 = 2;
const AHEAD: u64 = 16 << 20;
/// A round of fewer bytes is synced by the loop, if nothing is under way. (In a log of smaller segments, as
/// much fewer.) Measured: with 64 writers of 1 KiB a thread for each round took a quarter more CPU, and
/// with one of 1 MiB groups it wrote two fifths more.
const BESIDE: u64 = 512 << 10;
/// Clients' writes are refused while the log can list no more segments than these, and no entry is
/// taken at a third of them.
pub const LIST: u64 = 24;

#[derive(Clone, Debug)]
pub struct Config {
    pub node: u32,
    /// Every node of the cell, this one too, in order.
    pub nodes: Vec<u32>,
    pub dir: PathBuf,
    pub log: leader0_storage::Config,
    /// A segment ends once it has this many batches, or its entries this many bytes.
    pub segment: (usize, u64),
    /// The log's cap. A batch that waits at a gap past one turnover of the log is dropped, though it
    /// was acknowledged, and its writer's log takes no more (`Rejected`). A class's age or bytes do
    /// not lengthen that wait.
    pub retention_bytes: Option<u64>,
    /// From when readers could first see a batch. It stays up to 1.25 times that, and what a segment
    /// takes to fill; behind a writer stuck at a gap, up to twice both from when it was sent.
    pub retention_ms: Option<u64>,
    /// Streams, and classes of them, that keep this many bytes of their newest batches, and none
    /// for longer than so many ms (`Limits`): the leader's says it for the cell.
    pub keeps: BTreeMap<String, Option<(u64, Option<u64>)>>,
    /// Tiered classes, and streams, that the archive keeps for so many ms (`remote_retention_ms`,
    /// `Limits::remote`): the leader's says it for the cell.
    pub remotes: BTreeMap<String, u64>,
    /// How often what is past its age goes.
    pub retention_interval_ms: u64,
    /// There is an archive: nothing is dropped that it has not, and a segment ends too once what is
    /// in it is so old (ms), for the archive to have it. On every node the same.
    pub archive: Option<u64>,
    /// How long who asks waits for an answer, at least: what `expire` is given.
    pub waits_ms: u64,
    pub dedup: Option<dedup::Window>,
    /// What each tenant may have in the log.
    pub shares: Arc<Shares>,
    /// The most writer logs that a stream may have for a client's append to open one more (`Limits::logs`): the
    /// leader's says it for the cell. More than `table::LOGS_MAX` is that.
    pub max_writer_logs_per_stream: u64,
}

/// The directory of a cell's log, in the node's: not where leader0 up to 0.10 looks for one.
pub const LOG: &str = "entries";

/// Puts a manifest where a node of leader0 up to 0.10 looks for its log first, of a format it
/// does not know: it says so and stops, and changes nothing. Refused where its own is.
fn mark(dir: &Path) -> Result<()> {
    let at = dir.join("log").join("MANIFEST");
    // (magic, format, number, no body, checksum: `Manifest::encode` in leader0-storage)
    let mut b = [&b"PCMF"[..], &1000u32.to_le_bytes(), &[0; 12]].concat();
    b.extend(crc32c::crc32c(&b).to_le_bytes());
    b.resize(64 << 10, 0);
    match std::fs::read(&at) {
        Ok(was) if was == b => {}
        Ok(was) => {
            let format = was.strip_prefix(b"PCMF").and_then(|f| op::u32_at(f, 0));
            ensure!(
                !format.is_some_and(|f| f < 1000),
                "{}: a data directory of leader0 0.10 or before: this release does not read it, \
                 and nothing copies its streams into a cell yet: keep the 0.10 cluster \
                 (docs/ARCHITECTURE.md, \"Not built yet\")",
                dir.display()
            );
            anyhow::bail!(
                "corrupt: {} does not read, and there is no cell.json: empty the data directory \
                 for the node to join as a new disk",
                at.display()
            )
        }
        Err(e) if e.kind() == ErrorKind::NotFound => {
            std::fs::create_dir_all(dir.join("log"))?;
            seg::place(&at, |w| Ok(w.write_all(&b)?), |_| Ok(()))?;
            File::open(dir)?.sync_all()?;
        }
        Err(e) => return Err(e.into()),
    }
    Ok(())
}

/// What `cell.json` says its disk is written as: 1 from Core's batch format 4 on, 2 from a vote's
/// record kept in its `Meta` (`wal::hard_record`). A change to what a log's records hold that a
/// build before would misread bumps it.
const DISK: u32 = 2;

/// `cell.json`: what a disk is.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Disk {
    /// `DISK` (0: a build of before, which wrote none).
    #[serde(default)]
    format: u32,
    /// Drawn when the directory was made (rule `new_name`).
    nonce: u32,
    formed: Vec<u64>,
    /// The cell's line: a number drawn each time it was made again from one disk (`form_alone`).
    line: Vec<u64>,
}

/// The cell this disk is of was made again without it (rule `older_stops`).
#[derive(Debug)]
pub struct Heir(u32);
impl std::error::Error for Heir {}
impl std::fmt::Display for Heir {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(
            f,
            "this node's cell was made again from the disk of another, as node {} says: empty this \
             node's data directory for it to join",
            self.0
        )
    }
}

/// This node's log ends before what the leader heard from it: the disk said that it had synced, and
/// had not. What else it forgot, a vote too, nobody knows.
#[derive(Debug)]
pub struct Short(u64, u64);
impl std::error::Error for Short {}
impl std::fmt::Display for Short {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(
            f,
            "corrupt: this node's log ends at entry {}, and it told its leader that it has entry {}: \
             its disk lost what it had synced. Empty its data directory for it to join as a new disk",
            self.0, self.1
        )
    }
}

/// Makes the disk of `cfg` a cell's one member, on an operator's word that the others are gone:
/// blank ones join it then. All its log is the cell's (rule `whole_tail`): the last of it may have
/// been acknowledged. Returns the log's end. A crash in the middle leaves a cell that has no
/// majority, for the command to be given again. Writers of up to `epoch` may lack something in it
/// that they were told is stored, and learn so (`Kind::Again`).
pub fn form_alone(cfg: &Config, rand: u64, epoch: u64) -> Result<u64> {
    let open = || Core::<()>::open(cfg.clone(), rand);
    let mut c = open()?;
    // (first of all: a disk of before must find another cell here, rule `apart`)
    c.disk.line.push(rand);
    match c.formed() {
        true => c.disk.write(&cfg.dir)?,
        // (of nodes that never were: till the last write below it has no majority)
        false => {
            let of = |&n: &u32| match n == cfg.node {
                true => c.me,
                false => raft_id(n, (rand >> 32) as u32 | 1),
            };
            let members = cfg.nodes.iter().map(of).collect();
            c.form(members)?
        }
    }
    let mut h = c.hard();
    h.commit = c.last();
    c.wal.write(&[], Some(&h), h.commit, true)?;
    drop(c);
    // (its members are what the whole log comes to)
    let mut c = open()?;
    while c.applied < c.last() {
        let (was, mut out) = (c.applied, Out::default());
        if c.begin(0, &mut out)? {
            c.sync(&mut out)?;
        }
        let at = was + 1;
        ensure!(
            c.applied > was,
            "corrupt: entry {at} does not read, and there is no peer to have it from"
        );
    }
    let m = c.members();
    ensure!(
        m.voters.contains(&c.me) || m.voters_outgoing.contains(&c.me),
        "this disk is no member of its cell: it was made good by another"
    );
    let mut changes = vec![];
    if !m.voters_outgoing.is_empty() {
        changes.push(vec![]);
    }
    let change = |t, id| {
        let mut s = ConfChangeSingle::default();
        s.set_change_type(t);
        s.node_id = id;
        vec![s]
    };
    if !m.voters.contains(&c.me) {
        changes.push(change(ConfChangeType::AddNode, c.me));
    }
    let others = m.voters.iter().filter(|&&id| id != c.me);
    changes.extend(others.map(|&id| change(ConfChangeType::RemoveNode, id)));
    let mut h = c.hard();
    (h.term, h.vote) = (h.term + 1, 0);
    let mut entries: Vec<Entry> = (c.last() + 1..)
        .zip(changes)
        .map(|(index, changes)| {
            let mut cc = ConfChangeV2::default();
            cc.set_changes(changes.into());
            let mut e = Entry {
                index,
                term: h.term,
                data: cc.write_to_bytes().expect("a change of members").into(),
                ..Entry::default()
            };
            e.set_entry_type(EntryType::EntryConfChangeV2);
            e
        })
        .collect();
    // (of no time: no leader's clock is asked)
    let mut again = 0u64.to_le_bytes().to_vec();
    op::put(&mut again, Kind::Again, 0, 0, &[&epoch.to_le_bytes()]);
    entries.push(Entry {
        index: c.last() + 1 + entries.len() as u64,
        term: h.term,
        data: again.into(),
        ..Entry::default()
    });
    h.commit = c.last() + entries.len() as u64;
    c.wal.write(&entries, Some(&h), h.commit, true)?;
    Ok(h.commit)
}

/// A node's Raft id: a disk's, never the id of one lost (rule `new_name`).
pub fn raft_id(node: u32, nonce: u32) -> u64 {
    (nonce as u64) << 32 | node as u64
}
pub fn node_of(id: u64) -> u32 {
    id as u32
}

/// Whether an op's second would undo what came between, and so would a late one.
fn once(k: Kind) -> bool {
    matches!(k, Kind::Delete | Kind::Command | Kind::Recorded)
}

/// Whether an op of kind `k` goes by its group's time (`by`): a delete's and a command's, and an
/// append's, whose client is told at its time that nobody knows what became of it, and sends it again
/// (rule `late_appends` of `CellLate`, crates/models/src/cell_late.rs). A commit of a group's position
/// is answered so too (`expire`) and goes by none here: it is a few bytes, and fills no log.
fn timed(k: Kind) -> bool {
    once(k) || k == Kind::Append
}

/// When the first of the deletes and commands in a queued group is given up, by this node's clock, or sooner:
/// none is sent or put in the log from then on (`CellYoung` in crates/models/src/cell_cut.rs).
fn by(g: &[u8]) -> u64 {
    u64_at(g, 0).unwrap_or(0)
}

fn sooner(g: &mut [u8], than: u64) {
    let by = by(g).min(than);
    g[..op::GROUP_HEAD].copy_from_slice(&by.to_le_bytes());
}

/// Group `g` without its deletes, commands and appends, but for the leader's own (tag 0), which nobody
/// waits for.
// ponytail: all of them go by the earliest, a newer one too; a time for each if cells are held up often
fn without(g: &[u8], late: fn(Kind) -> bool) -> Vec<u8> {
    let mut left = u64::MAX.to_le_bytes().to_vec();
    let ops = op::ops(g, op::GROUP_HEAD).unwrap_or_default();
    for o in ops.iter().filter(|o| !late(o.kind) || o.tag == 0) {
        left.extend_from_slice(&g[o.at - op::OP_HEAD..o.at + o.len]);
    }
    left
}

/// Holds the node's directory `dir`, which one process at a time does.
pub fn lock(dir: &Path) -> Result<File> {
    // (first of all: what a crash left is taken away by who opens it, and to another process what
    // this node just put there looks like it)
    std::fs::create_dir_all(dir)?;
    let lock = File::create(dir.join("LOCK"))?;
    let got = lock.try_lock().map_err(std::io::Error::from);
    let held = matches!(&got, Err(e) if e.kind() == ErrorKind::WouldBlock);
    ensure!(
        !held,
        leader0_storage::Error::Locked(dir.display().to_string())
    );
    got?;
    Ok(lock)
}

pub(crate) struct Wait<R> {
    req: R,
    kind: Kind,
    head: Vec<u8>,
    body: Bytes,
    at: u64,
    /// By the core before this one, or it may have been.
    given: bool,
    /// The bytes that the leader there is was given for it.
    with: u64,
    /// What an append says of the stream it opens: kept whole (`op::Op::whole`), tiered (`op::Op::tier`).
    opens: (bool, bool),
}

/// A request's outcome: applied at entry `idx`.
#[derive(Clone, Debug, PartialEq)]
pub struct Answer<R> {
    pub req: R,
    pub idx: u64,
    /// Of its batch, if it had one.
    pub ident: u64,
    /// None: not known.
    pub done: Option<Done>,
}

pub struct Out<R> {
    pub send: Vec<(u32, Peer)>,
    pub done: Vec<Answer<R>>,
    /// Barriers met (`barrier`): the entry each is at.
    pub met: Vec<(u64, u64)>,
    /// Batches of the watched streams, as readers may see them now.
    /// (No bytes: its entry does not read.)
    pub shown: Vec<(u32, Rec, Option<Bytes>)>,
    /// Make this segment's files, and say `sealed`.
    pub seal: Option<SnapHead>,
    /// This node's disk lacks what its peers' logs no longer hold: copy node's, then open anew.
    pub copy: Option<u32>,
}

impl<R> Default for Out<R> {
    fn default() -> Out<R> {
        Out {
            send: vec![],
            done: vec![],
            met: vec![],
            shown: vec![],
            seal: None,
            copy: None,
        }
    }
}

/// The batch of the edition's that the leader last put in the log (`Core::note`).
#[derive(Default)]
struct Noting {
    /// Its identity and its stream, or None: nothing was due.
    out: Option<(u64, String)>,
    /// Since which tick that is so, and in which term.
    at: usize,
    term: u64,
    /// The last entry applied when it was looked at.
    applied: u64,
    /// The streams passed over, which did not take theirs.
    passed: Vec<String>,
}

/// The ticks that such a batch has to be applied in.
const NOTE: usize = 500;

pub struct Core<R> {
    /// Held while the node has its directory.
    _lock: File,
    pub cfg: Config,
    disk: Disk,
    pub me: u64,
    raft: Option<RawNode<Store>>,
    ready: Option<Ready>,
    /// The rounds that are under way to the disk, as the log and as Raft number them, and what each says
    /// once it is there.
    under_way: VecDeque<(u64, u64, Vec<Message>)>,
    pub wal: Wal,
    pub table: Table,
    pub segs: Segs,
    pub applied: u64,
    /// What the log has of each tenant's, and what this leader's has past what is applied.
    pub count: Count,
    tail: Tail,
    /// Entries through here are in a snapshot of the table.
    snapped: u64,
    /// The bytes on disk of the indexes, the log's own too, as the last segment was sealed.
    indexes: u64,
    /// A segment whose index an entry that does not read keeps from being made.
    unsealed: Option<(SnapHead, Damaged)>,
    /// Or one whose files found no room on the disk; and the tick to try again at.
    crowded: Option<(SnapHead, usize)>,
    /// Of this run, in what it asks the leader.
    run: u64,
    /// How often this run asked for a barrier.
    pub barriers: u64,
    /// This node's clock that nobody sets, in ms, as it was told before each round, and before
    /// each word of a peer's.
    pub mono: u64,
    /// When it asked for the newest barrier that it passed; and for each that it was answered and did
    /// not pass yet, with the entry. And when it last asked for the lease alone.
    lease: Option<u64>,
    named: VecDeque<(u64, u64)>,
    renewed: Option<u64>,
    /// The files are without what goes below this.
    unlinked: u64,
    /// What that snapshot says retention took, and what the one being written will: only that
    /// goes from the disk (rule `drop_sealed`). A node that restarts knows of no other drop till
    /// it has read its log again, and would serve what it lacks as a gap.
    sealed_drop: (u64, u64),
    /// The log's end and the tick when this node put its last drop in the log.
    dropping: Option<(u64, usize)>,
    noting: Noting,
    /// The terms it led in, the last of them, and the edition's batches of its that were stored.
    pub led: (u64, u64),
    pub noted: u64,
    /// So of what was said to be stored.
    storing: Option<(u64, usize)>,
    /// When the first entry past the newest segment came that is not the cell's own.
    begun: Option<usize>,
    /// Since when the log's last segment has one, or a drop, in ticks here and, if it was there at the start,
    /// by its time: it ends once that is a quarter of the age, or a quiet cell would never let go of it.
    holds: Option<(usize, u64)>,
    /// The first such entry that is not stored, or how far it is known that there is none, and when it
    /// came.
    owed: (u64, Option<u64>),
    /// Bytes of the entries of the segment being filled.
    filled: u64,
    /// An owner wrote a checkpoint, or a stream was deleted: what is kept may have less to it. And the
    /// tick from which it may be written again for that.
    freed: (bool, usize),
    sealing: bool,
    /// Ops to be put in the log here, or sent to the leader: groups, the last still filling.
    queue: Vec<Vec<u8>>,
    waiting: FxHashMap<u64, Wait<R>>,
    /// Those that the leader there is was not given, in order, and maybe some that wait no more. And the
    /// bytes that it was given and that wait still.
    own: VecDeque<u64>,
    with: u64,
    next_tag: u64,
    /// Whom the ops that wait were given to, and in which term.
    given: (u64, u64),
    /// Those below it were given to a leader once.
    sent: u64,
    pub peers: BTreeMap<u32, Said>,
    /// By how much each peer's is ahead of this node's, or less, as it said over the link there is.
    ahead: BTreeMap<u32, i64>,
    /// The disk each node said last that it runs on, over a link that may be gone since.
    disks: BTreeMap<u32, u64>,
    /// The other nodes that it has not heard since it started: till it has, it neither votes nor
    /// follows, for its disk may be an older copy of itself, and it have forgotten what it said
    /// (crates/models/src/cell_rewind.rs, whose rules are named here).
    unheard: BTreeSet<u32>,
    /// The last entry of those that had more than it as it heard them, term first.
    floors: BTreeMap<u32, (u64, u64)>,
    /// Those of these that are away, and for how many ticks.
    away: BTreeMap<u32, usize>,
    /// The nodes that it went on without.
    pub went_on: u64,
    /// `ALONE`, but for a test.
    alone: usize,
    /// As the leader said it: how far its disk has the log, and how far every member's.
    said: (u64, u64),
    /// And as this node said it last, as a leader.
    says: (u64, u64),
    /// As the leader said it: through which entry every member that may show what it has applied the log
    /// (`done_by_all`, rule `every` of `CellDeleteAck`).
    said_done: u64,
    /// As a leader: what each member, by its Raft id, said it may show (`Shows`), and when it was last
    /// heard (by `mono`) and in which term; and the term it leads in, and since when.
    heard_done: BTreeMap<u64, Heard>,
    leads_since: (u64, u64),
    /// Its questions to the leader that are not over (`Core::barrier`), by number, with when it asked;
    /// and as a leader, each member's that it heard, with what it had committed then (`asks`).
    asking: VecDeque<(u64, u64)>,
    asked_of: BTreeMap<u64, VecDeque<Asked>>,
    /// The entry of the newest delete it applied, or of a move, which may bring a floor; at the start,
    /// all it had applied (a floor's answer waits for it, `Control::Floor`).
    pub deleted: u64,
    /// Whom this node handed the lead to last.
    handed: Option<u64>,
    /// The last tick at which a majority was known to have room (`open`), or it did not lead.
    sure: usize,
    /// And the last at which one was known to have the room that is kept for deletes (`small`).
    near: usize,
    /// Whether it is `open` for a peer that is away and may have room, and whether some of what is
    /// `held` was let in so.
    guess: bool,
    doubt: bool,
    /// Why no node leads, as said last.
    told_why: Option<String>,
    /// A change of members was applied in this round.
    changed: bool,
    pub watched: FxHashSet<u32>,
    pub keys: Option<Keys>,
    snapshots: Vec<(u64, usize)>,
    /// The leader's term and this node's commit when it last answered an offer of a copy with
    /// where its log is.
    offered: (u64, u64),
    /// The leader's: a peer that answered, in a term, that its log ends before what it had said it
    /// has, and since which tick (rule `keeps_match`).
    lost: BTreeMap<(u64, u64), usize>,
    ticks: usize,
    /// The leader this node took for dead, till another leads, and at which tick.
    dead: Option<(u64, usize)>,
    /// And the node, till it is heard of: then it was not. With the tick it was last heard at.
    doubted: Option<(u32, usize)>,
    /// Ticks of silence before the next leader is taken for dead.
    patience: usize,
    /// When that last changed.
    calm: usize,
    /// The last round left some of what is committed for the next one to apply.
    lags: bool,
    /// Bytes read back at the start.
    pub scanned: u64,
    /// The bytes free on this node's disk past its reserve, as `has` was told last.
    spare: i64,
    /// The bytes free when `has` was told last, less what was taken since. Is not even `a_segment`
    /// left, it takes no entry, so that the log never meets a disk that is full, which would end
    /// the node (rule `floor`).
    left: u64,
    /// The bytes free on the disk alone, as told last.
    free: u64,
    /// And that was less than these entries take, on top of it: the leader's next.
    needs: u64,
    /// `left` as `has` was told it. And whether what is queued waits for the next time.
    told: u64,
    held: bool,
    /// The node copies a peer's files: it takes nothing of its peers.
    pub copying: bool,
    /// As it leads: clients' writes are taken (`room`).
    open: bool,
    /// The last snapshot's bytes.
    snap: u64,
    /// Damaged entries asked of the peers.
    asked: BTreeMap<u64, BTreeSet<String>>,
}

/// Whether group `g` is a drop, or what lets the next take more (rule `stores_shut`). The leader's own:
/// nobody waits for it.
fn frees(g: &[u8]) -> bool {
    // (it is `alone`: the first op's kind says it)
    let own = |&k: &u8| {
        [Kind::Drop, Kind::Stored, Kind::Indexed]
            .map(|k| k as u8)
            .contains(&k)
    };
    g.get(op::GROUP_HEAD).is_some_and(own)
}

/// How far a peer's term may be past this node's: more elections than there will ever be. A term is on
/// the disk for good, so one that is close to the last there is would leave none.
pub(crate) const TERMS: u64 = 1 << 32;

/// Raft's library panics at numbers that no node of ours says, and a panic ends the node. Who says one
/// is broken, or holds the peers' token and is none: its link goes, and nothing else. (A heartbeat that
/// names an entry past the log's end is what this node's own disk may have caused: `Short`.)
fn sound<S: raft::Storage>(m: &Message, r: &raft::Raft<S>) -> Result<()> {
    use MessageType::*;
    let (kind, last) = (m.get_msg_type(), r.raft_log.last_index());
    // (only a question that is passed on has no term)
    let term = (m.term == 0) == (kind == MsgReadIndex) && m.term <= r.term.saturating_add(TERMS);
    // (a node is offered a copy, and asks for none)
    let term = term && m.request_snapshot == 0;
    let ok = match kind {
        MsgAppend => {
            let next = |(i, e): (u64, &Entry)| {
                Some(e.index) == m.index.checked_add(i) && (1..=m.term).contains(&e.term)
            };
            // (0 is what Raft has for the term of an entry that is not there)
            (m.index == 0) == (m.log_term == 0) && (1..).zip(m.entries.iter()).all(next)
        }
        MsgReadIndex | MsgReadIndexResp => m.entries.len() == 1,
        // (to a leader: of its own log)
        MsgAppendResponse => {
            (m.term, r.state) != (r.term, StateRole::Leader) || m.index.max(m.reject_hint) <= last
        }
        _ => true,
    };
    // (or it has entries that this node, which lost some, no longer has)
    ensure!(
        term && ok,
        "a {kind:?} with numbers that no node says to one whose log ends at {last}"
    );
    Ok(())
}

impl<R> Core<R> {
    /// The node on `cfg.dir`, as a crash left it or new. `rand`: random, for a new disk's name
    /// and this run's requests.
    pub fn open(cfg: Config, rand: u64) -> Result<Core<R>> {
        let held = lock(&cfg.dir)?;
        Core::open_held(cfg, rand, held, &Recovery::default())
    }

    /// `open` of a directory that `lock` holds, which says in `rec` how far it is.
    pub fn open_held(cfg: Config, rand: u64, lock: File, rec: &Recovery) -> Result<Core<R>> {
        let keys = cfg.dedup.map(Keys::new);
        let dir = &cfg.dir;
        // (rule `start_syncs`: the process before may have ended between a name and its sync, and
        // what is gone by from here on is not to go with the power)
        File::open(dir)?.sync_all()?;
        if let Ok(up) = File::open(dir.join("..")) {
            up.sync_all()?; // (one that this user may not read is made by who set the node up)
        }
        crate::copy::take(dir)?;
        let p = dir.join("cell.json");
        let disk = match std::fs::read(&p) {
            Ok(b) => Disk::of(&b).with_context(|| format!("corrupt: {}", p.display()))?,
            Err(e) if e.kind() == ErrorKind::NotFound => {
                // (a log with no name is not a new disk: its votes would be another's)
                ensure!(
                    !dir.join(LOG).join("MANIFEST").exists() && seg::list(dir, "snap")?.is_empty(),
                    "corrupt: a log or a snapshot, and no cell.json in {}",
                    dir.display()
                );
                mark(dir)?;
                let d = Disk {
                    nonce: (rand >> 32) as u32 | 1,
                    ..Disk::default()
                };
                d.write(dir)?;
                d
            }
            Err(e) => return Err(e.into()),
        };
        rec.phase("snapshot", "entries", 0);
        let (head, table) = match seg::list(dir, "snap")?.last() {
            Some(&n) => seg::load(&seg::name(dir, "snap", n))?,
            None => {
                let conf = ConfState {
                    voters: disk.formed.clone(),
                    ..ConfState::default()
                };
                let h = SnapHead {
                    conf,
                    ..SnapHead::default()
                };
                (h, Table::new(1))
            }
        };
        let segs = Segs::open(dir, &head, table.left.oldest)?;
        let snap = std::fs::metadata(seg::name(dir, "snap", head.seg)).map_or(0, |m| m.len());
        rec.steps.total.store(head.upto, Relaxed);
        rec.at(head.upto);
        // (the log counts its segments itself)
        rec.phase("log segments", "segments", 0);
        let mut log = cfg.log.clone();
        log.progress = rec.steps.clone();
        let wal = Wal::open(log, head.conf, (head.upto, head.term))?;
        rec.done();
        // (`form` writes to it before the disk says that it is of a cell. Without it the node would
        // vote again in terms it voted in, and miss entries that it said it had)
        ensure!(
            disk.formed.is_empty() || wal.next_lsn() > 0,
            "corrupt: this node of a cell lost its log ({}): empty its data directory for it to \
             join as a new disk, or put the log back",
            cfg.log.dir.display()
        );
        ensure!(
            !disk.formed.is_empty() || (head.upto, wal.store.last()) == (0, 0),
            "corrupt: a log or a snapshot, and the cell.json of a new disk, in {}",
            cfg.dir.display()
        );
        ensure!(
            head.upto == 0 || wal.store.last() >= head.upto,
            "corrupt: the log ends before a snapshot does, at entry {}",
            head.upto
        );
        // (a disk that lied of the newest snapshot let go of the log before it)
        ensure!(
            raft::Storage::first_index(&wal.store)? <= head.upto + 1,
            "corrupt: the log starts after the newest snapshot ends, at entry {}",
            head.upto
        );
        let others = cfg.nodes.iter().filter(|&&n| n != cfg.node);
        let unheard = others.copied().collect();
        let shares = cfg.shares.clone();
        let mut c = Core {
            _lock: lock,
            me: raft_id(cfg.node, disk.nonce),
            indexes: indexes(&cfg)?,
            cfg,
            disk,
            raft: None,
            ready: None,
            under_way: VecDeque::new(),
            scanned: wal.stats().recovery_scanned_bytes,
            wal,
            table,
            segs,
            applied: head.upto,
            count: head.count.read(shares),
            tail: Tail::default(),
            snapped: head.upto,
            unsealed: None,
            crowded: None,
            run: rand,
            barriers: 0,
            mono: crate::clock::mono(),
            lease: None,
            named: VecDeque::new(),
            renewed: None,
            unlinked: 0,
            sealed_drop: (0, 0),
            dropping: None,
            noting: Noting::default(),
            led: (0, 0),
            noted: 0,
            storing: None,
            begun: None,
            holds: None,
            owed: (0, None),
            filled: 0,
            // (it may have been before this node started)
            freed: (true, 0),
            sealing: false,
            queue: vec![],
            waiting: FxHashMap::default(),
            own: VecDeque::new(),
            with: 0,
            // (an answer to a request of the run before is none of this one's)
            // (0 is the cell's own ops')
            next_tag: rand << 32 | 1,
            given: (0, 0),
            sent: rand << 32 | 1,
            peers: BTreeMap::new(),
            ahead: BTreeMap::new(),
            disks: BTreeMap::new(),
            unheard,
            floors: BTreeMap::new(),
            away: BTreeMap::new(),
            went_on: 0,
            told_why: None,
            alone: ALONE,
            said: (0, 0),
            says: (0, 0),
            said_done: 0,
            heard_done: BTreeMap::new(),
            leads_since: (0, 0),
            asking: VecDeque::new(),
            asked_of: BTreeMap::new(),
            deleted: head.upto,
            handed: None,
            changed: false,
            sure: 0,
            near: 0,
            guess: false,
            doubt: false,
            watched: FxHashSet::default(),
            keys,
            snapshots: vec![],
            offered: (0, 0),
            lost: BTreeMap::new(),
            ticks: 0,
            dead: None,
            doubted: None,
            patience: PATIENCE,
            calm: 0,
            lags: false,
            asked: BTreeMap::new(),
            spare: i64::MAX,
            left: u64::MAX,
            free: u64::MAX,
            needs: 0,
            told: u64::MAX,
            held: false,
            copying: false,
            open: true,
            snap,
        };
        c.sealed_drop = (c.table.left.oldest, 0);
        // (what is applied again adds nothing to that)
        c.holds = c.wal.begun(lasts).map(|ms| (0, ms));
        c.count.dropped(c.wal.store.first());
        if c.formed() {
            c.start()?;
        } else if c.cfg.nodes.len() == 1 {
            c.form(vec![c.me])?;
        }
        Ok(c)
    }

    pub fn formed(&self) -> bool {
        !self.disk.formed.is_empty()
    }

    /// `ROUND`, or a segment where that is less.
    fn a_round(&self) -> u64 {
        ROUND.min(self.cfg.log.segment_size)
    }

    fn start(&mut self) -> Result<()> {
        let c = raft::Config {
            id: self.me,
            election_tick: ELECTION_TICKS,
            // (each tick: its followers count the leader's silence in ticks)
            heartbeat_tick: 1,
            applied: self.applied,
            // (what a node short of room takes is taken a message at a time)
            max_size_per_msg: (self.cfg.log.segment_size / 4).min(4 << 20),
            max_inflight_msgs: 256,
            max_committed_size_per_ready: self.a_round(),
            check_quorum: true,
            pre_vote: true,
            ..raft::Config::default()
        };
        let logger = slog::Logger::root(slog::Discard, slog::o!());
        self.raft = Some(RawNode::new(&c, self.wal.store.clone(), &logger)?);
        if self.cfg.nodes.len() == 1 {
            self.raft.as_mut().expect("just made").campaign()?;
        }
        Ok(())
    }

    /// This disk is of the cell of `members` from its start (rule `form_needs_all`: the lowest
    /// node says so, once every node's disk is new; the others on its word).
    fn form(&mut self, members: Vec<u64>) -> Result<()> {
        ensure!(
            self.wal.store.last() == 0,
            "a log before its cell was formed"
        );
        // (a log that was never written to is a lost one from here on)
        self.wal.write(&[], None, 0, true)?;
        let disk = Disk {
            nonce: self.disk.nonce,
            formed: members.clone(),
            line: self.disk.line.clone(),
            ..Disk::default()
        };
        // (its failure is the storage's, which stops the node)
        disk.write(&self.cfg.dir).map_err(|e| {
            let of = |e| leader0_storage::Error::Io(e).into();
            e.downcast().map_or_else(|e| e, of)
        })?;
        self.disk = disk;
        self.wal.store.set_conf(ConfState {
            voters: members,
            ..ConfState::default()
        });
        self.start()
    }

    pub fn say(&self) -> Said {
        Said {
            id: self.me,
            formed: self.disk.formed.clone(),
            line: self.disk.line.clone(),
            speaks: SPEAKS,
            spare: self.spare,
            closed: self.leads() && !self.open,
            floor: self.floor() || self.copying,
            end: self.wal.store.synced(),
            term: self.term(),
            last: self.end(),
            // (the segment being filled, the one that `copy::receive` leaves free, and the log's manifest)
            whole: (256 << 10)
                + (self.wal.packed(self.cfg.log.segment_size) + 2) * self.cfg.log.segment_size
                + self.indexes
                + self.segs.old_len()
                + self.snap,
            clock: 0, // (the node's to say)
            mono: self.mono,
        }
    }

    /// Its log's last entry as Raft has it, on the disk or not, term first.
    fn end(&self) -> (u64, u64) {
        let log = self.raft.as_ref().map(|r| &r.raft.raft_log);
        log.map_or((0, 0), |l| (l.last_term(), l.last_index()))
    }

    /// The last entry that it applied, term first.
    fn newest_applied(&self) -> (u64, u64) {
        let log = self.raft.as_ref().map(|r| &r.raft.raft_log);
        let term = log.and_then(|l| l.term(self.applied).ok());
        (term.unwrap_or(0), self.applied)
    }

    /// Whether it waits for the others' word, or for a log as new as they said that they have.
    pub fn waits_for_peers(&self) -> bool {
        !self.unheard.is_empty() || self.lacks(self.end())
    }

    /// Why no node leads, where an emptied data directory is behind it: its new disk has no vote
    /// till a leader takes it in (rule `new_name`), and there is none without the others.
    fn waits_why(&self) -> Option<String> {
        if self.leader().is_some() {
            return None;
        }
        let voters = self.members().voters;
        // (the members it was formed with, as one says them, till it has the cell's files)
        let formed = self.peers.values().flat_map(|s| &s.formed);
        let mut had = voters.iter().chain(formed);
        if !voters.contains(&self.me) && had.any(|&v| node_of(v) == self.cfg.node && v != self.me) {
            return Some(
                "this node's data directory is new and its cell had the node already: it has no \
                 vote, and waits for a leader to take it in"
                    .into(),
            );
        }
        let new = |&(&n, s): &(&u32, &Said)| {
            !voters.contains(&s.id) && voters.iter().any(|&v| node_of(v) == n)
        };
        let (&emptied, _) = self.peers.iter().find(new)?;
        let away = voters.iter().filter(|&&v| {
            let n = node_of(v);
            v != self.me && n != emptied && self.peers.get(&n).is_none_or(|s| s.id != v)
        });
        let away: Vec<u32> = away.map(|&v| node_of(v)).collect();
        Some(format!(
            "node {emptied}'s data directory was emptied: its new disk has no vote till a leader \
             takes it in, and no majority is there for one without nodes {away:?}"
        ))
    }

    /// `waits_why`, when it is not what was said last.
    pub fn tells_why(&mut self) -> Option<String> {
        let why = self.waits_why();
        if why == self.told_why {
            return None;
        }
        self.told_why.clone_from(&why);
        why
    }

    /// Whether the leader leaves out an answer that a peer's log ends before what it said it has,
    /// and what was committed: its disk lost it, and Raft, out of touch with it (`Probe`), would
    /// fill it again from there. Left out, the leader's next heartbeat names its match, past that
    /// end, and the peer ends (`Short`; rule `keeps_match` of `CellRewind`). Only for a while: a
    /// log that is other there rather than shorter no heartbeat ends, and is filled (`ends_first`).
    fn keeps_match(&mut self, m: &Message) -> bool {
        let answers = m.get_msg_type() == MessageType::MsgAppendResponse;
        let r = self.raft.as_ref().map(|r| &r.raft);
        let leads = r.filter(|r| answers && r.state == StateRole::Leader && m.term == r.term);
        let Some((r, p)) = leads.and_then(|r| Some((r, r.prs().get(m.from)?))) else {
            return false;
        };
        if !m.reject || m.reject_hint >= p.matched.min(r.raft_log.committed) {
            // (and what an earlier term left)
            let term = r.term;
            self.lost.retain(|&(t, f), _| t == term && f != m.from);
            return false;
        }
        // (from its first such answer in this term)
        let at = *self.lost.entry((r.term, m.from)).or_insert(self.ticks);
        self.ticks - at < KEEPS_MATCH
    }

    /// Whether a log that ends there may lack what this node once said it has (rule `takes_end`).
    fn lacks(&self, end: (u64, u64)) -> bool {
        self.floors.values().any(|&f| end < f)
    }

    /// What the others say that they have, to a node that started (rules `hears`, `hears_all`).
    fn learn(&mut self) {
        let (end, me) = (self.end(), self.me);
        let Some(r) = &mut self.raft else { return };
        // (one may have said its term before this node was in a cell)
        let far = r.raft.term.saturating_add(TERMS);
        for (n, s) in self.peers.iter().filter(|p| p.1.term <= far) {
            if self.unheard.remove(n) {
                // (rules `takes_term`, `vote_spent`: whom it voted for in that term, if it did, it
                // may have forgotten)
                if s.term > r.raft.term {
                    r.raft.become_follower(s.term, 0);
                    r.raft.vote = me;
                } else if s.term == r.raft.term && s.term > 0 && r.raft.vote == 0 {
                    r.raft.vote = me;
                }
                if s.last > end {
                    self.floors.insert(*n, s.last);
                }
            } else if let Some(f) = self.floors.get_mut(n) {
                *f = s.last.min(*f); // (rule `lets_go`)
            }
        }
    }

    /// It has waited long enough for one that is away (rule `goes_on`): in one stretch (`counts_away`),
    /// of which the time that the third is there counts (`with_another`), if it is not all of the cell.
    fn go_on(&mut self) {
        let has = self.newest_applied();
        self.floors.retain(|_, f| has < *f);
        let waits = self.unheard.iter().chain(self.floors.keys());
        let mut away: BTreeSet<u32> = waits.copied().collect();
        away.retain(|n| !self.peers.contains_key(n));
        self.away.retain(|n, _| away.contains(n));
        if self.peers.is_empty() && self.members().voters != [self.me] {
            return;
        }
        for n in away {
            let ticks = self.away.entry(n).or_default();
            *ticks += 1;
            if *ticks < self.alone {
                continue;
            }
            self.unheard.remove(&n);
            self.floors.remove(&n);
            self.went_on += 1;
            eprintln!(
                "this node goes on without word of node {n}: if its own disk was put back from an \
                 older copy, what was acknowledged since may be lost"
            );
        }
    }

    pub fn leader(&self) -> Option<u32> {
        let id = self.raft.as_ref()?.raft.leader_id;
        (id != 0).then_some(node_of(id))
    }

    pub fn leads(&self) -> bool {
        self.raft
            .as_ref()
            .is_some_and(|r| r.raft.state == StateRole::Leader)
    }

    pub fn term(&self) -> u64 {
        self.raft.as_ref().map_or(0, |r| r.raft.term)
    }

    pub fn members(&self) -> ConfState {
        self.wal.store.conf()
    }

    /// Whether what this node has applied through entry `at`, its log's end when it was asked,
    /// may be told a reader as all there is (rules `whole_tail`, `blank_silent`).
    pub fn may_end(&self, at: u64) -> bool {
        // (rule `tells_late`)
        let late = self.unheard.is_empty() && !self.lacks(self.newest_applied());
        late && self.applied >= at && self.formed() && self.members().voters.contains(&self.me)
    }

    pub fn last(&self) -> u64 {
        self.wal.store.last()
    }

    /// Whether `id` is still the disk its node runs on, as far as is known: a lost one's is a
    /// member until its swap, and holds nothing.
    fn stands(&self, id: u64) -> bool {
        self.disks.get(&node_of(id)).is_none_or(|&d| d == id)
    }

    /// The nodes whose disks have entry `idx`, as far as this one knows (rules `ack_copies`,
    /// `counts_new`, `told_new`): it applied the entry, so its own does.
    pub fn copies(&self, idx: u64) -> Vec<u32> {
        let Some(r) = &self.raft else {
            return vec![];
        };
        let mut v = vec![self.cfg.node];
        if self.leads() {
            let prs = r.raft.prs().iter();
            let has = prs.filter(|(id, p)| p.matched >= idx && self.stands(**id));
            v.extend(has.map(|(&id, _)| node_of(id)));
        } else if self.said.1 >= idx {
            let c = self.members();
            let stand = c.voters.iter().filter(|&&id| self.stands(id));
            v.extend(stand.map(|&id| node_of(id)));
        } else if self.said.0 >= idx {
            let leads = Some(r.raft.leader_id).filter(|&id| id != 0 && self.stands(id));
            v.extend(leads.map(node_of));
        }
        v.sort_unstable();
        v.dedup();
        v
    }

    /// Through which entry every member that may show a reader what it has applied the log (rules `every`,
    /// `lease_over` of `CellDeleteAck`, crates/models/src/cell_delete_ack.rs): as a leader, by what each
    /// said, leaving out one it heard nothing of for longer than a lease, whose lease is over (each
    /// counted as heard when this node began to lead); else as the leader said it. Never more than
    /// this node applied. (Rule `asks`: a member's lease is the answer to its own ReadIndex, counted from
    /// when it asked, and the leader heard that ask: a member whose messages are lost begins none.)
    pub fn done_by_all(&self) -> u64 {
        let Some(r) = &self.raft else {
            return self.applied;
        };
        if r.raft.state != StateRole::Leader {
            return self.said_done.min(self.applied);
        }
        // (what one said in an earlier term it still applied; but it was not heard in this one)
        let term = r.raft.term;
        let now = Some(self.leads_since).filter(|l| l.0 == term);
        let since = now.map_or(self.mono, |l| l.1);
        let ids = r.raft.prs().iter().map(|(&id, _)| id);
        let mut all = self.applied;
        for id in ids.filter(|&id| id != self.me) {
            let h = self.heard_done.get(&id).copied();
            let h = h.unwrap_or(Heard {
                at: since,
                ..Heard::default()
            });
            if self.mono.saturating_sub(h.at.max(since)) <= SILENT {
                all = all.min(h.done.max(self.shows_of(id, &h, term)));
            }
        }
        all
    }

    /// The least entry that member `id` may show a reader by what it said in `h` (rules `quiet`,
    /// `shows`, `pending` of `CellDeleteQuiet`), and by the questions of its that this node answered with
    /// what it had committed then, and that it did not say are over (rules `covers`, `by_seq`); 0 if it
    /// said nothing in this term.
    fn shows_of(&self, id: u64, h: &Heard, term: u64) -> u64 {
        if h.term != term {
            return 0;
        }
        let asked = self.asked_of.get(&id).into_iter().flatten();
        // (one asked a lease and more ago begins no lease, by a clock that is slow within the bound)
        let open = |a: &&Asked| a.at + SILENT > self.mono && (a.run != h.run || a.seq > h.seen);
        let named = asked.filter(open).map(|a| a.commit).min();
        named.map_or(h.from, |n| n.min(h.from))
    }

    /// The least entry this node may show a reader now, or once it applied what an answer named: none
    /// while it holds no lease and waits for none (`Shows::from`, rules `shows`, `pending` of
    /// `CellDeleteQuiet`).
    fn shows(&self) -> u64 {
        let named = self.named.iter().filter(|n| n.0 + LEASE > self.mono);
        let named = named.map(|n| n.1).min().unwrap_or(u64::MAX);
        match self.fresh() {
            true => named.min(self.applied),
            false => named,
        }
    }

    /// Through which of its questions each is over (`Shows::seen`): answered, or asked a lease ago.
    fn seen(&mut self) -> u64 {
        while (self.asking.front()).is_some_and(|a| a.1 + LEASE <= self.mono) {
            self.asking.pop_front();
        }
        self.asking.front().map_or(self.barriers, |a| a.0 - 1)
    }

    /// What this node says with each of Raft's messages (`Peer::Raft`).
    fn says_shows(&mut self, all: u64) -> Shows {
        self.pass();
        Shows {
            done: self.applied,
            all,
            from: self.shows(),
            seen: self.seen(),
            run: self.run ^ self.me,
        }
    }

    /// Asks the cell for `kind` of `head` and `body`: answered in a later round's `done`.
    /// `at` is when it came, by the clock that `expire` goes by.
    pub fn submit(&mut self, kind: Kind, head: Vec<u8>, body: Bytes, req: R, at: u64) {
        let tag = self.next_tag;
        self.next_tag += 1;
        self.own.push_back(tag);
        let wait = Wait {
            req,
            kind,
            head,
            body,
            at,
            given: false,
            with: 0,
            opens: (false, false),
        };
        self.waiting.insert(tag, wait);
    }

    /// As `submit`, for an append that says of the stream it opens whether it is kept whole
    /// (`Stream::whole`) and whether it is tiered (`Stream::tier`).
    pub fn submit_opening(
        &mut self,
        head: Vec<u8>,
        body: Bytes,
        req: R,
        at: u64,
        opens: (bool, bool),
    ) {
        let tag = self.next_tag;
        self.submit(Kind::Append, head, body, req, at);
        if let Some(w) = self.waiting.get_mut(&tag) {
            w.opens = opens;
        }
    }

    /// What is waited for as the node starts over: whom to tell that nobody knows, and the deletes and
    /// commands, for `waits_on`.
    pub(crate) fn starts_over(&mut self) -> (Vec<R>, FxHashMap<u64, Wait<R>>) {
        self.with = 0;
        let mut left = std::mem::take(&mut self.waiting);
        let gone = left.extract_if(|_, w| !once(w.kind));
        (gone.map(|(_, w)| w.req).collect(), left)
    }

    /// What the core before this one, on the same node, was asked for and has not answered: it is given
    /// to nobody again, and answered as its time is over, or by its entry (rule `copied_waits`).
    pub(crate) fn waits_on(&mut self, before: FxHashMap<u64, Wait<R>>) {
        let of = before.into_iter();
        (self.waiting).extend(of.map(|(tag, w)| {
            let w = Wait {
                given: true,
                with: 0,
                ..w
            };
            (tag, w)
        }));
    }

    /// When the oldest that waits came.
    pub fn oldest_wait(&self) -> Option<u64> {
        self.waiting.values().map(|w| w.at).min()
    }

    /// Whether the leader has as much of this node's as it is given at once.
    fn has_enough(&self) -> bool {
        self.with >= GIVEN.min(self.cfg.log.segment_size)
    }

    /// Group `g` goes to nobody: what is this node's in it is with no leader.
    fn lets_go(&mut self, g: &[u8]) {
        let ops = op::ops(g, op::GROUP_HEAD).unwrap_or_default();
        for o in ops.iter().filter(|o| o.origin == self.cfg.node) {
            if let Some(w) = self.waiting.get_mut(&o.tag) {
                self.with -= std::mem::take(&mut w.with);
            }
        }
    }

    /// Queues of what waits as much as goes to the leader at once.
    fn enqueue(&mut self) {
        let (node, waits) = (self.cfg.node, self.cfg.waits_ms);
        while !self.has_enough()
            && let Some(tag) = self.own.pop_front()
        {
            let Some(w) = self.waiting.get_mut(&tag) else {
                continue;
            };
            let (kind, head, body, at) = (w.kind, w.head.clone(), w.body.clone(), w.at);
            let opens = w.opens;
            let len = op::OP_HEAD + head.len() + body.len();
            w.with = len as u64;
            self.with += len as u64;
            self.sent = self.sent.max(tag + 1);
            let g = self.group(len);
            op::put_opening(g, kind, opens, node, tag, &[&head, &body]);
            if timed(kind) {
                // (an eighth of the time is for clocks that do not run alike, rule `margin` of
                // `CellLate`: the leader reads a follower's time by its own clock)
                sooner(g, at.saturating_add(waits - waits / 8));
            }
        }
    }

    /// The largest op taken: an entry goes in one segment of the log, its record's head too, and no
    /// node reads a larger one than `MAX_BODY`.
    pub fn most(&self) -> usize {
        (self.wal.most() - 512).min(op::MAX_BODY)
    }

    /// The leader's own op, which `frees`: in a group of its own, for that is let through before what
    /// waits, and nothing with it (rule `in_line` of `CellDecide`).
    fn alone(&mut self, kind: Kind, body: &[&[u8]]) {
        let mut g = u64::MAX.to_le_bytes().to_vec(); // (`by`: it is never late)
        op::put(&mut g, kind, 0, 0, body);
        self.queue.push(g);
    }

    /// The largest batch taken. It is less than `most`, so that the tenant can be moved: an import
    /// of the batch alone is an op of the target's, and adds its own head to it.
    pub fn batch_most(&self) -> usize {
        self.most() - 1024
    }

    /// The group that an op of `len` bytes goes in.
    fn group(&mut self, len: usize) -> &mut Vec<u8> {
        // (a move takes an entry's batches of a stream together: an import of them is one op, and
        // adds its head and some words for each batch. So no more than half)
        let most = GROUP.min(self.most() / 2);
        if self
            .queue
            .last()
            .is_none_or(|g| frees(g) || g.len() > op::GROUP_HEAD && g.len() + len > most)
        {
            // (`by` goes before the ops, and the time once the group is an entry)
            self.queue.push(u64::MAX.to_le_bytes().to_vec());
        }
        self.queue.last_mut().expect("just made")
    }

    /// Asks the leader how far the log is committed: `Out::met` names `id` with an entry, and once
    /// this node applied it, it holds all that was acknowledged before it asked. None if no
    /// majority answers: asked again. (The rules are `CellAsks`'s.)
    pub fn barrier(&mut self, id: u64) {
        if let Some(r) = &mut self.raft {
            // (rule `new_name`. No two nodes, nor two runs of one, may ask by one name: Raft drops
            // the second. Nor may a question that is asked again: what a peer said of the first
            // would count for the second, and Raft answers all before that in its queue with it)
            self.barriers += 1;
            self.asking.push_back((self.barriers, self.mono));
            let name = [id, self.run ^ self.me, self.barriers, self.mono].map(u64::to_le_bytes);
            r.read_index(name.concat());
        }
    }

    /// A barrier that was asked for at `asked` names entry `idx`.
    fn named(&mut self, asked: u64, idx: u64) {
        match self.named.back_mut().filter(|n| n.1 == idx) {
            Some(n) => n.0 = n.0.max(asked),
            None => self.named.push_back((asked, idx)),
        }
        self.pass();
    }

    /// Lets go of the answers that this node passed, and of those that are too old to give a lease.
    fn pass(&mut self) {
        // (one that takes no entry is behind the next delete, and asks for no lease: it drops the one it
        // has, and every answer that could give it one back, so that no delete waits its lease out, rules
        // `quiet`, `pending` of `CellDeleteQuiet`)
        if self.floor() {
            self.lease = None;
            self.named.clear();
        }
        self.lease = self.passed();
        while (self.named.front()).is_some_and(|n| self.may_end(n.1) || n.0 + LEASE <= self.mono) {
            self.named.pop_front();
        }
    }

    /// When this node asked for the newest barrier it passed (rules `from_ask`, `applied_first`).
    fn passed(&self) -> Option<u64> {
        let named = self.named.iter().filter(|n| self.may_end(n.1));
        self.lease.max(named.map(|n| n.0).max())
    }

    /// Till when, by `mono`, what this node has now may be shown.
    pub fn until(&self) -> u64 {
        self.passed().map_or(0, |at| at + LEASE)
    }

    /// Whether this node may show what it has: it has all that was acknowledged `LEASE` ms ago.
    pub fn fresh(&self) -> bool {
        self.mono < self.until()
    }

    /// The simulator's draw of the election timeout: Raft's own is of no seed.
    #[cfg(test)]
    pub fn election(&mut self, draw: u64) {
        if let Some(r) = &mut self.raft {
            let n = ELECTION_TICKS;
            r.raft
                .set_randomized_election_timeout(n + draw as usize % n);
        }
    }

    /// Whether a round has something to do.
    pub fn due(&self) -> bool {
        let to = self.leader();
        let linked = to.is_some_and(|n| n == self.cfg.node || self.peers.contains_key(&n));
        let linked = linked && !self.busy();
        let more = !self.queue.is_empty() && !self.held;
        let more = more || !self.own.is_empty() && !self.has_enough();
        (linked && more && !self.hands_over())
            || self.raft.as_ref().is_some_and(RawNode::has_ready)
            || (self.under_way.front()).is_some_and(|w| self.wal.over(w.0))
    }

    /// Whether this node leads, and its disk has enough to write for now.
    fn busy(&self) -> bool {
        self.leads() && (self.wal.under_way() >= UNDER_WAY || self.wal.owes() >= AHEAD)
    }

    /// Whether a round's write is not on the disk yet, as far as this node was told.
    pub fn syncing(&self) -> bool {
        !self.under_way.is_empty()
    }

    /// `node` takes nothing for now: what is sent it is dropped, and Raft is told so.
    pub fn stuck(&mut self, node: u32) {
        if let Some(r) = &mut self.raft {
            let ids: Vec<u64> = r.raft.prs().iter().map(|p| *p.0).collect();
            for id in ids.into_iter().filter(|&id| node_of(id) == node) {
                r.report_unreachable(id);
            }
        }
    }

    /// Entries not on every member's disk, as the leader knows.
    pub fn behind(&self) -> u64 {
        let Some(r) = self.raft.as_ref().filter(|_| self.leads()) else {
            return 0;
        };
        let least = r.raft.prs().iter().map(|(_, p)| p.matched).min();
        self.last().saturating_sub(least.unwrap_or(0))
    }

    /// What this node's disk has `free`, or `None` if nobody knows; how many segments more its log can
    /// `list`; and the `reserve` that the config has for what goes on past the last client's write. It
    /// is told so before each round.
    pub fn has(&mut self, free: Option<u64>, list: u64, reserve: u64) {
        let of = |n: u64| i64::try_from(n).unwrap_or(i64::MAX);
        let keep = self.keep(reserve);
        // (what is written by now of the files that a step counts whole)
        // (and less what no disk has yet: rule `counts_queued`)
        let free = free.map(|f| (f + self.placed()).saturating_sub(self.wal.owes()));
        self.spare = free.map_or(i64::MAX, |f| of(f) - of(keep));
        self.left = free.unwrap_or(u64::MAX);
        self.free = self.left;
        // (rule `listed`: at the list's end the log takes nothing, whatever the disk has)
        let segs = |keep| {
            list.saturating_sub(keep)
                .saturating_mul(self.cfg.log.segment_size)
        };
        self.spare = self
            .spare
            .min(of(segs(0)) - of(LIST * self.cfg.log.segment_size));
        let left = self.a_step().saturating_add(segs(LIST / 3));
        self.left = self.left.min(left - (list <= LIST / 3) as u64);
        (self.told, self.held) = (self.left, false);
        if !self.floor() {
            self.needs = 0;
        }
        self.open = !self.leads() || self.room();
        // (what came since the last `give` was let in by the last look)
        self.doubt |= std::mem::take(&mut self.guess);
        if self.open {
            self.sure = self.ticks;
        } else if self.ticks - self.sure < AWAY {
            // (a peer that is away is not known to be short: what comes waits, `held`, till it is back)
            let here = |id| self.peers.get(&node_of(id)).is_some_and(|s| s.id == id);
            let voters = self.members().voters;
            let away = (voters.iter()).filter(|&&id| id != self.me && !here(id));
            let (has, _, most) = self.rooms(0);
            self.open = self.spare > 0 && has + away.count() >= most;
            self.guess = self.open;
        }
        let (has, _, most) = self.rooms(self.small());
        if !self.leads() || has >= most {
            self.near = self.ticks;
        }
    }

    /// The bytes on disk of a segment's snapshot, and of what streams keep, while they are made beside
    /// those there are: no more than these have.
    fn placed(&self) -> u64 {
        if !self.sealing {
            return 0;
        }
        let of = |kind| {
            let p = seg::name(&self.cfg.dir, kind, self.table.fill.seg - 1);
            let len = |p: &Path| std::fs::metadata(p).map_or(0, |m| m.len());
            len(&p).max(len(&p.with_extension("tmp")))
        };
        (of("old") + of("snap")).min(self.segs.old_len() + self.snap)
    }

    /// The segments that the log's next one has written: it, those made ahead, the index of the one
    /// before, and what is kept of the one a drop takes: by a class, or what a later entry showed.
    /// (64 KiB: the directories, and files' last blocks)
    fn roll(&self) -> u64 {
        let log = &self.cfg.log;
        log.segment_size * (3 + log.spares as u64) + (64 << 10)
    }

    /// The most that one entry may have written: the log goes to its next segment, and a snapshot
    /// and the file of what streams keep are made again beside those there are.
    pub fn a_step(&self) -> u64 {
        self.roll() + self.segs.old_len() + self.snap
    }

    /// Under this, no client's write is taken: the last one let in may begin a segment, and then the
    /// drop that frees some may.
    pub fn keep(&self, reserve: u64) -> u64 {
        reserve.max(self.roll()).saturating_add(self.a_step())
    }

    /// What deletes, and what a peer let in, may still take once no client's write is taken (positions are writes too).
    /// The rest is the drop's, which alone frees some (rule `gates_all`).
    fn small(&self) -> u64 {
        self.roll() / 2
    }

    /// What the others are told at once: who is not told goes on taking writes, and the rest. And
    /// that this node leads no more: they may have taken it for dead (rule `tells`).
    pub fn news(&self, s: &Said) -> [bool; 5] {
        let small = s.spare > -(self.small() as i64);
        [s.spare > 0, small, s.closed, s.floor, self.leads()]
    }

    /// How many of the cell's disks have room for a client's write and then for the drop that frees
    /// some, or for `past` more than that, how many are not known to have it, and how many make a
    /// majority (rules `reserve`, `majority`). A peer that is behind has less than it says, for what
    /// it lacks is still to come (rule `counts_lag`).
    fn rooms(&self, past: u64) -> (usize, usize, usize) {
        let least = -(past as i64);
        let prs = self.raft.iter().flat_map(|r| r.raft.prs().iter());
        let voters = self.members().voters;
        let mut n = (0, 0, voters.len() / 2 + 1);
        for (id, p) in prs.filter(|p| voters.contains(p.0)) {
            let s = self.peers.get(&node_of(*id)).filter(|s| s.id == *id);
            // (a new leader has not heard from Raft yet how far it is)
            let segs = |s: &Said| self.wal.past(p.matched.max(s.end)) as i64;
            let has = |s: &Said| s.spare > least + segs(s) * self.cfg.log.segment_size as i64;
            match s {
                _ if *id == self.me => n.0 += (self.spare > least) as usize,
                Some(s) if s.floor => n.1 += (s.spare > least) as usize,
                Some(s) => n.0 += has(s) as usize,
                None => n.1 += 1,
            }
        }
        n
    }

    /// Whether this disk and a majority with it have that room.
    fn room(&self) -> bool {
        let (has, _, most) = self.rooms(0);
        self.spare > 0 && has >= most
    }

    /// How many segments a drop may take with it: what streams keep of them is written before they
    /// go, on every disk that takes the drop. One is always within `a_step`.
    fn may_drop(&self) -> usize {
        let peers = self.peers.values().filter(|s| !s.floor);
        let least = peers.map(|s| s.spare).fold(self.spare, i64::min);
        1 + (least.max(0) as u64 / self.cfg.log.segment_size) as usize
    }

    /// Whether the files of the segment that is full may be begun: its index and a snapshot. What
    /// streams keep of what was dropped is written only as far as there is room (`may_write`).
    fn may_seal(&self) -> bool {
        self.left >= 2 * self.cfg.log.segment_size + self.snap
    }

    /// What must be free past what streams keep, as it is written: the log's next segment, and the
    /// snapshot. (The disk's end would end the node, again at each start)
    pub fn beside(&self) -> u64 {
        self.cfg.log.segment_size + self.snap
    }

    /// Whether clients' writes are taken here. (A node that is short takes none, though the cell may:
    /// it could not answer for one, as it takes no entry soon)
    pub fn takes(&self) -> bool {
        let closed = |n: u32| match n == self.cfg.node {
            true => !self.open,
            false => self.peers.get(&n).is_some_and(|s| s.closed),
        };
        self.spare > 0 && !self.leader().is_some_and(closed)
    }

    /// It takes no entry (rule `floor`).
    pub fn floor(&self) -> bool {
        self.left < self.a_step().saturating_add(self.needs)
    }

    /// Whether `node`'s files fit beside this node's own.
    pub fn may_copy(&self, node: u32) -> bool {
        let whole = self.peers.get(&node).map_or(0, |s| s.whole);
        // (its log goes, so how many segments that lists does not count)
        self.free >= self.a_step().saturating_add(whole)
    }

    /// The bytes that so many entries take, if there is room for them. (Twice theirs: the indexes of
    /// small ones take nearly as much, and each is framed)
    fn fits(&mut self, entries: usize, bytes: usize) -> std::result::Result<(), u64> {
        let cost = 2 * (bytes + 64 * entries) as u64;
        if self.left < self.a_step().saturating_add(cost) {
            return Err(cost);
        }
        self.left -= cost;
        Ok(())
    }

    /// A leader that is short has one that is not take the lead, for it would keep the cell closed;
    /// and one that takes no entry any that does, for it would drop nothing (rule `yields`). To a
    /// member that has all the log but its last few entries alone: Raft takes none while it sends
    /// those. (Some are always on their way, if clients delete or commit)
    fn yields(&mut self) -> bool {
        let floor = self.floor();
        if self.spare > 0 && !floor {
            return false;
        }
        let last = self.last();
        let Some(r) = &mut self.raft else {
            return false;
        };
        let better = |id| {
            let s = self.peers.get(&node_of(id)).filter(|s| s.id == id);
            s.is_some_and(|s| !s.floor && (floor || s.spare > 0))
        };
        let whole = |(id, p): &(&u64, &raft::Progress)| p.matched + 64 >= last && better(**id);
        let to = r.raft.prs().iter().find(whole).map(|p| *p.0);
        let Some(to) = to else { return false };
        r.transfer_leader(to);
        true
    }

    /// Has the peer that is furthest take the lead, which costs the cell no election's wait. False if
    /// this node does not lead, or no peer is there to take it.
    pub fn hand_over(&mut self) -> bool {
        let Some(r) = self
            .raft
            .as_mut()
            .filter(|r| r.raft.state == StateRole::Leader)
        else {
            return false;
        };
        let prs = r.raft.prs().iter();
        let spare = |id| self.peers.get(&node_of(id)).filter(|s| s.id == id);
        // (one that takes no entry cannot take the lead: it would be waited for in vain. Of two that
        // have as much, not who was to take it last: it did not, or gave it back. Rules `to_able`,
        // `another` of CellLeave)
        let last = self.handed;
        let of =
            |s: &Said, p: &raft::Progress| (!s.floor, p.matched, Some(s.id) != last, s.spare > 0);
        let there = prs.filter_map(|p| Some((*p.0, of(spare(*p.0)?, p.1))));
        let Some((to, _)) = there.max_by_key(|p| p.1) else {
            return false;
        };
        if r.raft.lead_transferee.is_none() {
            r.transfer_leader(to);
            self.handed = Some(to);
        }
        true
    }

    /// Whether a member's disk is known to be lost, its node on a new one, or a change of members is
    /// under way: till it is through, the cell may have no majority without this node.
    pub fn changing(&self) -> bool {
        let c = self.members();
        !c.voters_outgoing.is_empty() || c.voters.iter().any(|&id| !self.stands(id))
    }

    /// Whether it leads and waits for another to: it has nothing written till then, or till it does not.
    fn hands_over(&self) -> bool {
        (self.raft.as_ref()).is_some_and(|r| r.raft.lead_transferee.is_some())
    }

    /// Requests not answered yet, and the bytes not in the log yet.
    pub fn waits(&self) -> (usize, usize) {
        let own = self.own.iter().filter_map(|t| self.waiting.get(t));
        let queued = self.queue.iter().map(Vec::len).sum::<usize>();
        let own = own.map(|w| w.body.len()).sum::<usize>();
        (self.waiting.len(), queued + own)
    }

    /// Requests that came before `before` are waited for no more, a batch or a position that came before
    /// `soon`: their outcome is not known. (Those two are sent again anyway. An owner loses its stream by such
    /// an answer; and a leader takes a delete or a command up to near `before`: `by`)
    pub fn expire(&mut self, before: u64, soon: u64) -> Vec<R> {
        let old = self.waiting.extract_if(|_, w| match w.kind {
            Kind::Append | Kind::Commit => w.at < soon,
            _ => w.at < before,
        });
        let with = &mut self.with;
        let old: Vec<R> = old
            .map(|(_, w)| {
                *with -= w.with;
                w.req
            })
            .collect();
        if !old.is_empty() {
            self.own.retain(|t| self.waiting.contains_key(t));
        }
        // (nor given to whoever leads next: only what waits still, and no leader had, is. What one had is on
        // its way, should it lead again: `given` stays. And what a leader holds till a majority has room
        // stays, but for deletes and commands: `by`)
        if !old.is_empty() && self.leader().is_none() {
            self.queue.clear();
        }
        old
    }

    /// A tick of the clock: `now_ms` for the leader's retention.
    pub fn tick(&mut self, now_ms: u64) {
        self.ticks += 1;
        self.go_on();
        let due = self.raft.as_ref().is_some_and(|r| {
            r.raft.state != StateRole::Leader
                && r.raft.election_elapsed + 1 >= r.raft.randomized_election_timeout()
        });
        let mute = due && !self.may_ask();
        self.pass();
        // (a third of it: one that is lost, in an election say, is asked again in time. Clients wait
        // for a node that has none)
        let every = if self.fresh() { LEASE / 3 } else { LEASE / 15 };
        // (nor does one that takes no entry ask: what it is answered it would not pass)
        if self.renewed.is_none_or(|at| at + every <= self.mono) && !self.floor() {
            self.renewed = Some(self.mono);
            self.barrier(u64::MAX); // (nobody waits for it by that name)
        }
        let Some(r) = &mut self.raft else { return };
        if mute {
            // (it votes, and does not ask)
            (r.raft.leader_id, r.raft.election_elapsed) = (0, 0);
        }
        r.tick();
        self.watch();
        let Some(r) = &mut self.raft else { return };
        // (a peer whose copy failed asks again: Raft sends it nothing till it is told so)
        self.snapshots.retain_mut(|(id, left)| {
            *left -= 1;
            if *left == 0 {
                r.report_snapshot(*id, SnapshotStatus::Failure);
            }
            *left > 0
        });
        if self.leads() && !self.yields() {
            self.note(now_ms);
        }
        if self.leads() && self.ticks.is_multiple_of(10) {
            self.swap();
            // (it would wait till the lead is handed over, and be lost with it)
            if !self.yields() {
                self.retain(now_ms);
            }
        }
    }

    /// Whether there is a leader, a tick later. Raft's own timer is ten times later than what
    /// tells here, and random. It is still there for what this leaves without a leader. Who asks
    /// is safe whenever it asks: a majority votes, each for a log as new as its own, once a term
    /// (crates/models/src/failover.rs, whose rules are named here).
    fn watch(&mut self) {
        if self.ticks - self.calm >= CALM {
            self.patience = (self.patience - 1).max(PATIENCE);
            self.calm = self.ticks;
        }
        let Some(r) = &self.raft else { return };
        let (state, quiet) = (r.raft.state, r.raft.election_elapsed);
        if r.raft.leader_id != 0 {
            self.dead = None;
            if state == StateRole::Follower && quiet >= self.patience {
                self.forget(); // (rule `patience`)
            }
        } else if let Some((dead, since)) = self.dead {
            // (rules `again` and `stands_again`: a candidate's votes may be on their way, from a
            // slow disk too. One that nobody hears is left to Raft's timer)
            let due = match state {
                StateRole::Candidate => quiet >= 2 * PATIENCE,
                _ => self.first(dead),
            };
            if due && self.ticks - since < 2 * ELECTION_TICKS {
                self.ask();
            }
        }
    }

    /// Takes the leader for dead: asks to lead in its place, or votes for who does (rule `lift`:
    /// Raft gives no vote while it knows of a leader).
    fn forget(&mut self) {
        let Some(r) = &mut self.raft else { return };
        let dead = r.raft.leader_id;
        let heard = self.ticks - r.raft.election_elapsed.min(self.ticks);
        (r.raft.leader_id, r.raft.election_elapsed) = (0, 0);
        self.dead = Some((dead, self.ticks));
        self.doubted = Some((node_of(dead), heard));
        if self.first(dead) {
            self.ask();
        }
    }

    /// Whether this node is the one to ask, of those left (rule `first`: two that ask at once
    /// may each get one vote, their own).
    fn first(&self, dead: u64) -> bool {
        let c = self.members();
        let left = c.voters.iter().filter(|&&id| id != dead && self.stands(id));
        left.min_by_key(|&&id| node_of(id)) == Some(&self.me)
    }

    /// Whether the entries this node is to apply read. Raft reads them as it asks for votes, and
    /// stops the process at one that does not (`begin`), and as it leads at one that is not on the
    /// disk yet: a cell's one voter leads as it asks.
    fn may_ask(&self) -> bool {
        let written = |log: &raft::RaftLog<_>| log.persisted >= log.last_index();
        !self.waits_for_peers()
            && self.raft.as_ref().is_none_or(|r| written(&r.raft.raft_log))
            && self.reads_to(self.raft.as_ref().map_or(0, |r| r.raft.raft_log.committed))
    }

    /// (None that has more than a round to apply asks: it would read it all at once, at each question)
    fn reads_to(&self, committed: u64) -> bool {
        if self.lags {
            return false;
        }
        // (none: it is still to be written, and Raft has it)
        let last = committed.min(self.wal.store.last());
        (self.applied + 1..=last).all(|i| self.wal.store.entry(i).is_ok())
    }

    /// Asks the others whether they would vote for this node (rule `pre_vote`). It may be between
    /// a round's `begin` and its end, when a link breaks as it is written to: a question changes
    /// nothing that is to be on the disk, and leaves in the next round.
    fn ask(&mut self) {
        let may = self.may_ask();
        let Some(r) = &mut self.raft else { return };
        if r.raft.promotable() && may {
            let _ = r.campaign();
            r.raft.election_elapsed = 0;
        }
    }

    /// A peer whose disk was lost is a member under its new id once its disk holds a copy
    /// (rule `new_name`): one entry puts it in the old one's place.
    fn swap(&mut self) {
        let c = self.members();
        if !c.voters_outgoing.is_empty() {
            return;
        }
        let new = self
            .peers
            .iter()
            .find(|(_, s)| !s.formed.is_empty() && !c.voters.contains(&s.id));
        let Some((&node, said)) = new else { return };
        let step = |t, id| {
            let mut s = ConfChangeSingle::default();
            s.set_change_type(t);
            s.node_id = id;
            s
        };
        let gone = c.voters.iter().filter(|&&id| node_of(id) == node);
        let mut changes: Vec<_> = gone
            .map(|&id| step(ConfChangeType::RemoveNode, id))
            .collect();
        changes.push(step(ConfChangeType::AddNode, said.id));
        let mut cc = ConfChangeV2::default();
        cc.set_changes(changes.into());
        // (dropped while another change is under way: asked again at a later tick)
        let _ = self
            .raft
            .as_mut()
            .map(|r| r.propose_conf_change(vec![], cc));
    }

    /// Where retention would drop the log to now, if it is past the cell's bounds.
    fn over(&self, now_ms: u64) -> Option<u64> {
        let min = self.cfg.retention_ms.map(|ms| now_ms.saturating_sub(ms));
        let kept = self.segs.old_len();
        let past = |more| {
            let cap = self.cfg.retention_bytes?;
            self.wal.retire(Some(cap.saturating_sub(kept + more)), None)
        };
        // (each drop has the file of what is kept written again: so none by the cap is much smaller
        // than it, and what is past its age waits for a quarter of that, to go with more)
        let by_cap = past(0).and_then(|_| past(kept / 4));
        // (a file with no kept batch, only what waited at a gap and the log still has, keeps nothing)
        // ponytail: such a file is written again at each drop by age, however large; give it the quarter past
        // a size of its own if that ever shows
        let has = self.segs.old().is_some_and(|o| o.batches > 0);
        let more = |ms: u64| if has { ms / 4 } else { 0 };
        let late = |ms: u64| now_ms.saturating_sub(ms.saturating_add(more(ms)));
        let late = self.cfg.retention_ms.map(late);
        let by_age = late.and_then(|_| self.wal.retire(None, late));
        let by_age = by_age.and_then(|_| self.wal.retire(None, min));
        let to = by_cap.max(by_age)?;
        // (rule `stored_first`)
        let archived = self.cfg.archive.map(|_| self.table.left.stored + 1);
        let most = archived.unwrap_or(u64::MAX).min(self.snapped + 1);
        Some(to.min(most)).filter(|&to| to > self.table.left.oldest)
    }

    /// Whether retention has done here all it is due to: what the cell's last drop took is gone,
    /// and, at the node that says what goes (rule `drop_by_log`), its log is in its bounds. A
    /// follower's log is not quite the leader's in bytes (its seals, its last segment): it may be
    /// a little past its cap when the leader's is not, and waits for the next drop.
    pub fn retained(&self, now_ms: u64) -> bool {
        let to = self.sealed_drop.0;
        let done = to >= self.table.left.oldest && to <= self.unlinked;
        done && (!self.leads() || self.over(now_ms).is_none())
    }

    /// `Limits::logs` by this node's config.
    fn logs(&self) -> Option<u64> {
        Some(self.cfg.max_writer_logs_per_stream).filter(|&n| n < LOGS_MAX as u64)
    }

    /// The leader puts in the log what retention takes, for every node to take the same (rule
    /// `drop_by_log`): the segments of its own log past the cell's bounds, but for what streams
    /// keep of them.
    fn retain(&mut self, now_ms: u64) {
        if self.floor() {
            return;
        }
        // (one at a time: the last is not applied yet. It may have been lost, though)
        let due = |(end, at)| self.applied <= end && self.ticks < at + 500;
        if self.dropping.is_some_and(due) {
            return;
        }
        let left = &self.table.left;
        // (what the last one left is not known yet)
        let to = self.over(now_ms).filter(|_| self.unlinked >= left.oldest);
        let was = left
            .limits
            .last()
            .map_or(Limits::default(), |l| l.1.clone());
        // (an age that is longer now takes nothing back: `floors_rise`)
        let keep = |(k, c): (&String, &Option<(u64, Option<u64>)>)| {
            let had = was.most.get(k).copied().flatten().map_or(0, |k| k.from_ms);
            let from = |&(_, ms): &(u64, Option<u64>)| now_ms.saturating_sub(ms?).into();
            let due = |&ms: &u64| {
                ms >= had.saturating_add(self.cfg.retention_interval_ms) || to.is_some()
            };
            let from_ms = c.as_ref().and_then(from).filter(due).unwrap_or(0).max(had);
            (k.clone(), c.map(|(most, _)| Keep { most, from_ms }))
        };
        let most = self.cfg.keeps.iter().map(keep).collect();
        // (the archive's floor of a tiered class, raised as a disk's age is: `CellTier`'s `rem`)
        let remote = |(k, &ms): (&String, &u64)| {
            let had = was.remote.get(k).copied().unwrap_or(0);
            let from = now_ms.saturating_sub(ms);
            let due = from >= had.saturating_add(self.cfg.retention_interval_ms) || to.is_some();
            (k.clone(), if due { from.max(had) } else { had })
        };
        let remote = self.cfg.remotes.iter().map(remote).collect();
        // (all that is kept is to be half the cap at most, or the log would have no room)
        let least = self.wal.after(self.may_drop());
        let to = to.map(|to| to.min(least.unwrap_or(u64::MAX)));
        let (kept, cap) = (self.segs.kept_len(), self.cfg.retention_bytes);
        // (with shares, what one tenant's streams keep is in its own, and halves nobody's)
        let of = cap.map(|c| c.saturating_mul(1 + !self.cfg.shares.none() as u64));
        let halved = to.map_or(was.halved, |_| halved(was.halved, kept, of));
        // (a checkpoint that its owner writes no newer one of is not halved)
        if to.is_some() && cap.is_some_and(|c| kept > c) {
            eprintln!(
                "what streams keep is {kept} bytes, past retention_bytes: an owner with no newer \
                 checkpoint keeps all from its last on, and the log only the newest segments"
            );
        }
        let limits = Limits {
            halved,
            most,
            // (as the table has it, or it would be said for ever, and with no limit too: rules `as_table`,
            // `always_said` of `CellOwed`)
            taken: self.cfg.archive.map(|_| was.taken.unwrap_or(0)),
            logs: self.logs(),
            remote,
        };
        if to.is_none() && limits == was {
            // (and by now the table knows of the archive, if there is one: rule `stored_first`)
            return self.age(now_ms);
        }
        self.dropping = Some((self.wal.store.last(), self.ticks));
        let b = serde_json::to_vec(&(to.unwrap_or(left.oldest), limits)).expect("JSON");
        self.alone(Kind::Drop, &[&b]);
    }

    /// The leader puts in the log what time it is, if some of the edition's floors are due to rise by it
    /// (`CellAges`).
    fn age(&mut self, now_ms: u64) {
        let (t, every) = (&self.table, self.cfg.retention_interval_ms);
        if let Some(b) = t.edition.ages(now_ms, t.newest_ms, every) {
            self.dropping = Some((self.wal.store.last(), self.ticks));
            op::put(
                self.group(op::OP_HEAD + b.len()),
                Kind::Command,
                0,
                0,
                &[&b],
            );
        }
    }

    /// The leader puts in the log the batch that the edition is due to write, till it is there. (Rule
    /// `own_number` of `CellAudit`: one that comes twice is the same batch, and stored once.)
    /// One that is not there after a while is passed over, till the others' are: whatever keeps its
    /// stream from taking it, no other waits for it.
    // ponytail: one a tick, so 100 a second, and the others wait `NOTE` for each stream that takes
    // none; several in an entry if an edition ever has more to say
    fn note(&mut self, now_ms: u64) {
        let (applied, term, n) = (self.applied, self.term(), &mut self.noting);
        if self.led.1 != term {
            self.led = (self.led.0 + 1, term);
        }
        let late = self.ticks >= n.at + NOTE;
        // (what is due changes with an entry alone)
        if (n.applied, n.term) == (applied, term) && !late {
            return;
        }
        match n.out.take_if(|_| late) {
            Some((_, stream)) => n.passed.push(stream),
            None if late => n.passed.clear(),
            None => {}
        }
        let (n, t) = (&self.noting, &self.table);
        let here = |s: &str| t.marks.writes(s) && !n.passed.iter().any(|p| p == s);
        let b = t
            .edition
            .due(&here, now_ms, &crate::edition::writer(&self.disk.formed));
        let named = |b: &Bytes| Some((op::ident(b), op::Head::of(b)?.stream.to_string()));
        let out = b.as_ref().and_then(named);
        let sent = !late && (n.term, &n.out) == (term, &out);
        self.noting.applied = applied;
        if sent {
            return;
        }
        (self.noting.out, self.noting.term, self.noting.at) = (out, term, self.ticks);
        if let Some(b) = b {
            op::put(self.group(op::OP_HEAD + b.len()), Kind::Append, 0, 0, &[&b]);
        }
    }

    /// What the archive is to have next, on the leader: all from the first entry that is not stored
    /// to the newest snapshot.
    pub fn to_store(&self) -> Option<Sealed> {
        let stored = self.table.left.stored;
        self.cfg.archive.filter(|_| self.leads())?;
        // (what is stored by now is said, and not applied yet: or it was lost)
        let due = |(end, at)| self.applied <= end && self.ticks < at + 500;
        if self.snapped <= stored || self.storing.is_some_and(due) {
            return None;
        }
        // (the next one may have taken its place, and is asked for once it is `sealed`)
        let n = self.table.fill.seg - 1 - self.sealing as u32;
        Some(Sealed {
            first: stored + 1,
            node: self.cfg.node,
            line: self.disk.line.clone(),
            segs: self.segs.clone(),
            store: self.wal.store.clone(),
            snap: File::open(seg::name(&self.cfg.dir, "snap", n)).ok()?,
        })
    }

    /// The archive has every entry of `first` to `last`.
    pub fn stored(&mut self, first: u64, last: u64) {
        self.indexed(first, last, &[]);
    }

    /// `stored`, and the tiered streams' batches are where `index` says (`Table::indexed`).
    pub fn indexed(&mut self, first: u64, last: u64, index: &[(Box<str>, Chunk)]) {
        let b = [first, last].map(u64::to_le_bytes);
        if index.is_empty() {
            self.storing = Some((self.wal.store.last(), self.ticks));
            return self.alone(Kind::Stored, &[&b[0], &b[1]]);
        }
        let json = serde_json::to_vec(index).expect("an index is JSON");
        // (the pass is put again, and stored once the index of fewer entries fits)
        // ponytail: a run of so many tiered writers that its index is past an op is never logged; in ops
        // of their own, each after the one before, if that ever shows
        if json.len() + 16 > self.most() {
            eprintln!(
                "the archive's index of entries {first}-{last} is {} bytes, past an op",
                json.len()
            );
            return;
        }
        self.storing = Some((self.wal.store.last(), self.ticks));
        self.alone(Kind::Indexed, &[&b[0], &b[1], &json]);
    }

    /// The oldest entry of a client's that the archive has not, and since when (ms). (Each entry is
    /// read once.)
    pub fn unstored(&mut self) -> Option<(u64, u64)> {
        let next = self.table.left.stored + 1;
        if self.owed.0 < next {
            self.owed = (next, None);
        }
        while self.owed.1.is_none() && self.owed.0 <= self.applied {
            // (one that does not read here is counted by the next that does)
            let b = self.wal.store.entry(self.owed.0).ok().flatten();
            self.owed.1 = b.filter(|b| clients(b)).and_then(|b| u64_at(&b, 0));
            self.owed.0 += self.owed.1.is_none() as u64;
        }
        self.owed.1.map(|ms| (self.owed.0, ms))
    }

    /// The connection to `node` ended: what it was given may be lost.
    pub fn lost(&mut self, node: u32) {
        self.peers.remove(&node);
        self.ahead.remove(&node); // (rule `by_link`)
        self.stuck(node);
        if let Some(r) = &mut self.raft {
            let to = &mut r.raft.lead_transferee;
            *to = to.filter(|&id| node_of(id) != node);
        }
        let ids = self.members().voters;
        ids.into_iter()
            .filter(|&id| node_of(id) == node)
            .for_each(|id| self.unoffer(id));
        if !self.leads() && self.leader() == Some(node) {
            self.forget(); // (rule `link_end`)
        }
        self.doubted = self.doubted.filter(|d| d.0 != node);
        if node_of(self.given.0) == node && self.given.0 != self.me {
            self.given = (0, 0);
        }
    }

    /// The copy that `id` was offered is over, if there is one: it said where its log ends, or its
    /// connection did. Raft would send it nothing till `tick` gives the offer up, and what comes
    /// after its log may be dropped by then: it would copy for ever.
    fn unoffer(&mut self, id: u64) {
        let Some(r) = &mut self.raft else { return };
        let of = r.raft.prs().get(id).map(|p| p.state);
        if of == Some(raft::ProgressState::Snapshot) {
            r.report_snapshot(id, SnapshotStatus::Failure);
            self.snapshots.retain(|s| s.0 != id);
        }
    }

    /// Refused: a node of another cell than this disk's (rule `apart`), one made again from it or
    /// one it was made again from.
    fn apart(&self, node: u32, s: &Said) -> Result<()> {
        ensure!(
            s.speaks == SPEAKS,
            "node {node} is of another release, and speaks {} where this one speaks {SPEAKS}",
            s.speaks
        );
        let d = &self.disk;
        if d.formed.is_empty()
            || s.formed.is_empty()
            || (&d.formed, &d.line) == (&s.formed, &s.line)
        {
            return Ok(());
        }
        if d.formed == s.formed && s.line.starts_with(&d.line) {
            return Err(Heir(node).into());
        }
        anyhow::bail!(
            "node {node}'s disk is of another cell, or of this one before it was made again: empty \
             its data directory for it to join"
        )
    }

    /// `node` says `p`.
    pub fn heard(&mut self, node: u32, p: Peer, out: &mut Out<R>) -> Result<()> {
        if let Some((_, heard)) = self.doubted.filter(|d| d.0 == node) {
            self.doubted = None;
            // (rule `grows`: it was slow. But nobody is ever as patient as rule `outlasts` has it, and
            // the next silent leader would be replaced later for nothing)
            if self.ticks - heard <= MOST_PATIENCE {
                self.patience = (2 * self.patience).min(MOST_PATIENCE);
                self.calm = self.ticks;
            }
        }
        match p {
            Peer::Said(s) => {
                // (`learn` takes it. One with no cell has no term, and a copy to take first)
                let far = self.raft.is_some() && s.term > self.term().saturating_add(TERMS);
                ensure!(!far, "node {node} says a term that no node is in");
                self.apart(node, &s)?;
                self.disks.insert(node, s.id);
                let ahead = s.mono.wrapping_sub(self.mono) as i64;
                self.ahead.insert(node, ahead);
                self.peers.insert(node, s);
                self.look(out)?;
                self.learn();
            }
            Peer::Raft(mut m, synced, full, shows) => {
                // (rules `quiet`, `hears`: it answers nobody, one that leads in an old term neither)
                let asks = matches!(
                    m.get_msg_type(),
                    MessageType::MsgRequestVote | MessageType::MsgRequestPreVote
                );
                if !self.unheard.is_empty() || asks && self.lacks((m.log_term, m.index)) {
                    return Ok(());
                }
                // (`may_ask`: nor is the lead taken, or a commit that a vote's answer says)
                if m.get_msg_type() == MessageType::MsgTimeoutNow && !self.may_ask() {
                    return Ok(());
                }
                if m.commit_term > 0 && !self.reads_to(m.commit) {
                    m.commit_term = 0;
                }
                // (rule `beats`: a heartbeat's commit is by what the leader counts as this node's, which
                // it may have forgotten with the rest: it may hold another entry there)
                let lacking = self.lacks(self.end());
                let Some(r) = &mut self.raft else {
                    return Ok(());
                };
                // (one for the disk this node had before, or from the one its peer had)
                if m.to != self.me || node_of(m.from) != node {
                    return Ok(());
                }
                // (a copy that is offered too: it goes no further than to be asked for, but by a term that
                // no node is in)
                sound(&m, &r.raft)?;
                if m.get_msg_type() == MessageType::MsgSnapshot {
                    // it is past what the leader's log still has: it takes a copy of its files,
                    // if they are ahead of its own log (rules `newer_only`, `copy_behind`: a copy
                    // of less would take entries back that it said it holds). If they are not,
                    // Raft answers with where this log is.
                    let to = m.get_snapshot().get_metadata();
                    let has = self.wal.store.term_of(to.index) == Some(to.term);
                    let at = (m.term, r.raft.raft_log.committed);
                    if to.index > self.applied && !has && at.1 > 0 && self.offered != at {
                        // (the leader may not know of the copy this node just took: it is told
                        // where the log is, as for an offer that is old, and offers again if its
                        // own does not go back that far. Without that, a cell that is written to
                        // offers a copy for ever)
                        self.offered = at;
                        m.mut_snapshot().mut_metadata().index = 0;
                    } else if to.index > self.applied && !has {
                        if m.term >= r.raft.term {
                            out.copy = Some(node);
                        }
                        return Ok(());
                    }
                }
                // (a leader names no entry that its member did not say it has. Raft stops the process)
                let beats = m.get_msg_type() == MessageType::MsgHeartbeat;
                if beats && m.term >= r.raft.term && m.commit > r.raft.raft_log.last_index() {
                    return Err(Short(r.raft.raft_log.last_index(), m.commit).into());
                }
                if beats && lacking {
                    m.commit = 0;
                }
                if self.keeps_match(&m) {
                    return Ok(());
                }
                // (what goes in the log: a ReadIndex's answer has its question as an entry, on no disk. One
                // that it drops would hold a delete's answer up, `CellDeleteQuiet`)
                let bytes = m.entries.iter().map(|e| e.data.len()).sum();
                if m.get_msg_type() == MessageType::MsgAppend
                    && !m.entries.is_empty()
                    && let Err(cost) = self.fits(m.entries.len(), bytes)
                {
                    // (it falls behind, and is sent them again. Too much for all there is: the
                    // leader is told to send none)
                    if self.left == self.told {
                        self.needs = cost;
                    }
                    return Ok(());
                }
                // (to one that takes none, none is read from the disk either: Raft would, for each
                // word of it)
                let deaf = self.peers.get(&node).is_some_and(|s| s.floor);
                self.wal.store.hold.store(deaf, Relaxed);
                let r = self.raft.as_mut().context("a message of no cell")?;
                let from = m.from;
                let ends = m.get_msg_type() == MessageType::MsgAppendResponse && !m.reject;
                let log = &r.raft.raft_log;
                let older = m.get_msg_type() == MessageType::MsgRequestPreVote
                    && (m.log_term, m.index) < (log.last_term(), log.last_index());
                // (rule `covers`: a member's question that a leader answers names what it has committed now
                // or more, Raft's ReadIndex)
                let term = m.term;
                let pre = matches!(
                    m.get_msg_type(),
                    MessageType::MsgRequestPreVote | MessageType::MsgRequestPreVoteResponse
                );
                let asked = (m.get_msg_type() == MessageType::MsgReadIndex)
                    .then(|| m.entries.first())
                    .flatten()
                    .filter(|_| r.raft.state == StateRole::Leader)
                    .and_then(|e| Some((u64_at(&e.data, 8)?, u64_at(&e.data, 16)?)))
                    .map(|(run, seq)| Asked {
                        run,
                        seq,
                        commit: r.raft.raft_log.committed,
                        at: self.mono,
                    });
                let stepped = r.step(*m);
                self.wal.store.hold.store(false, Relaxed);
                if deaf && let Some(p) = r.raft.mut_prs().get_mut(from) {
                    p.pause();
                }
                match stepped {
                    Ok(()) | Err(raft::Error::StepPeerNotFound | raft::Error::ProposalDropped) => {}
                    Err(e) => return Err(e).context("a message of a peer"),
                }
                if r.raft.leader_id == from {
                    self.said = (synced, full);
                }
                // (rule `leader_word`: of its leader, in its term; one that stepped down says 0)
                let lead = r.raft.leader_id == from && r.raft.state != StateRole::Leader;
                if lead && term == r.raft.term {
                    self.said_done = shows.all;
                }
                // (rule `after_apply`: what a member says it applied. One that leads says what all did, never
                // more than it applied. What it may show is of the term it said it in, `CellDeleteQuiet`)
                if r.raft.state == StateRole::Leader {
                    let was = self.heard_done.get(&from).copied().unwrap_or_default();
                    // (a ReadIndex is of no term, a pre-vote of one the member is not in yet: what it
                    // says it may show is kept from before, rule `terms` of `CellDeleteTerms`)
                    let of = match term == r.raft.term && !pre {
                        false => was,
                        true => Heard {
                            term,
                            ..shows.into()
                        },
                    };
                    let h = Heard {
                        done: was.done.max(shows.done),
                        at: self.mono,
                        ..of
                    };
                    self.heard_done.insert(from, h);
                    let mono = self.mono;
                    let of = self.asked_of.entry(from).or_default();
                    of.extend(asked);
                    // (rule `by_seq`: those it said are over, of the run it said it of)
                    of.retain(|a| a.at + SILENT > mono && (a.run != h.run || a.seq > h.seen));
                }
                let free = r.raft.leader_id == 0 && r.raft.state != StateRole::Candidate;
                if older && free && self.dead.is_some() {
                    self.ask(); // (rule `newer_asks`)
                }
                if ends {
                    // (it took a copy before, or needs none)
                    self.unoffer(from);
                }
            }
            Peer::Ops(by, term, b) => {
                // (a node that leads no more drops them, and one that led before and leads again those of
                // then: their node gives each leader what it may have again. What it may not, a delete,
                // would take what another stored since: rule `term` of `CellGiven`. One that was held up on
                // its way may have been given up, and more written since: rule `takes`)
                let late = self.mono >= by;
                let ops = op::ops(&b, 0).context("a peer's ops cut short")?;
                if self.leads() && term == self.term() {
                    // (an append too goes by the time it came with: rule `late_appends` of `CellLate`,
                    // its `Forward`)
                    for o in ops.iter().filter(|o| !(late && timed(o.kind))) {
                        let end = o.at + o.len;
                        let g = self.group(end - o.at + op::OP_HEAD);
                        g.extend_from_slice(&b[o.at - op::OP_HEAD..end]);
                        if timed(o.kind) {
                            sooner(g, by);
                        }
                    }
                }
            }
            Peer::Want(idx, streams) => {
                if idx <= self.applied
                    && let Ok(Some(e)) = self.wal.store.whole(idx)
                {
                    out.send.push((node, Peer::Have(e)));
                } else if idx < self.unlinked
                    && !streams.is_empty()
                    // (an answer that does not read here either is none)
                    && let Ok(Some(parts)) = self.segs.kept(idx, &streams)
                {
                    out.send.push((node, Peer::Kept(idx, streams, parts)));
                }
            }
            Peer::Have(e) if self.asked.remove(&e.index).is_some() => {
                match self.wal.store.entry(e.index) {
                    Ok(None) => self.segs.mend_whole(e.index, e.data),
                    _ => self.wal.again(&e)?,
                }
            }
            Peer::Kept(idx, streams, parts) => {
                if let Some(of) = self.asked.get_mut(&idx)
                    && streams.iter().any(|s| of.remove(s))
                {
                    // (none is left if this was all of it: what else was asked is asked again)
                    if of.is_empty() {
                        self.asked.remove(&idx);
                    }
                    self.segs.mend(idx, streams, parts);
                }
            }
            Peer::Have(_) => {}
            Peer::Rate(_) | Peer::Rated(..) => {} // (the node's)
        }
        Ok(())
    }

    /// Whether entry `d` reads; if not, the peers are asked for it, now and again.
    fn read_again(&mut self, d: &Damaged, out: &mut Out<R>) -> bool {
        if self.reads(d) {
            return true;
        }
        if !self.asked.contains_key(&d.0) || self.ticks.is_multiple_of(50) {
            self.restore(d, out);
        }
        false
    }

    fn reads(&self, d: &Damaged) -> bool {
        let mended = !d.1.is_empty() && d.1.iter().all(|s| self.segs.mends(d.0, s));
        mended || matches!(self.wal.store.entry(d.0), Ok(Some(_)))
    }

    /// Entry `d` does not read here: every peer is asked for it. True once it was put back.
    pub fn restore(&mut self, d: &Damaged, out: &mut Out<R>) -> bool {
        if self.reads(d) {
            return true;
        }
        self.asked.entry(d.0).or_default().extend(d.1.clone());
        let want = |&n| (n, Peer::Want(d.0, d.1.clone()));
        out.send.extend(self.peers.keys().map(want));
        false
    }

    /// As `restore`, for what a scrub found on the disk: this node may have an entry in memory still.
    pub fn rotten(&mut self, d: &Damaged, out: &mut Out<R>) -> Result<()> {
        match self.wal.store.whole(d.0) {
            Ok(Some(e)) if d.1.is_empty() => {
                // (asked again before the scrub saw that it is back)
                if self.wal.store.on_disk(d.0).is_err() {
                    self.wal.again(&e)?;
                }
            }
            _ => _ = self.restore(d, out),
        }
        Ok(())
    }

    /// A disk in no cell looks at what its peers said for one.
    fn look(&mut self, out: &mut Out<R>) -> Result<()> {
        if self.formed() {
            return Ok(());
        }
        let of = self.peers.values().find(|s| s.formed.contains(&self.me));
        if let Some(members) = of.map(|s| s.formed.clone()) {
            self.form(members)?;
        } else if let Some((&n, _)) = self.peers.iter().find(|(_, s)| !s.formed.is_empty()) {
            out.copy = Some(n);
            return Ok(());
        } else if self.cfg.nodes.first() == Some(&self.cfg.node)
            && self.cfg.nodes[1..]
                .iter()
                .all(|n| self.peers.contains_key(n))
        {
            let ids = self.peers.values().map(|s| s.id).chain([self.me]).collect();
            self.form(ids)?;
        } else {
            return Ok(());
        }
        let said = self.say();
        out.send
            .extend(self.peers.keys().map(|&n| (n, Peer::Said(said.clone()))));
        Ok(())
    }

    /// Whether `begin` lets go of segments of the log, which it syncs.
    pub fn sheds(&self) -> bool {
        self.sealed_drop.0 > self.unlinked
    }

    /// The first half of a round: false if there is nothing to do. `out.send` may go before
    /// `sync`, and `out.done` was decided by entries on a majority of the disks.
    pub fn begin(&mut self, now_ms: u64, out: &mut Out<R>) -> Result<bool> {
        self.wal.round();
        // (in every round, one with nothing to write too: a log that is full takes no write till
        // something is dropped)
        if self.ends(now_ms) && self.wal.end()? {
            // (its snapshot is the drop's to have made: `full`)
            self.holds = None;
        }
        if !self.sealing && self.may_seal() && self.full() {
            out.seal = Some(self.cut());
        }
        if self.sheds() {
            let to = self.sealed_drop.0;
            self.wal.drop_to(to)?;
            self.segs.drop_to(to)?;
            self.unlinked = to;
            // (a segment that this node cut elsewhere stays whole)
            self.count.dropped(self.wal.store.first());
        }
        // (of what those wrote too)
        self.told(out)?;
        if let Some((_, d)) = self.unsealed.clone()
            && self.read_again(&d, out)
        {
            out.seal = self.unsealed.take().map(|u| u.0);
        }
        let now = self.ticks;
        if self.may_seal()
            && let Some((h, _)) = self.crowded.take_if(|c| c.1 <= now)
        {
            out.seal = Some(h);
        }
        // (Raft stops the process at an entry it is to apply that does not read: looked at first)
        let next = self.applied + 1;
        if let Some(r) = &self.raft
            && next <= r.raft.raft_log.committed
            // (none: it is still to be written, in this round)
            && self.wal.store.look(next).is_err()
            && !self.read_again(&Damaged(next, vec![]), out)
        {
            ensure!(
                !self.peers_of().is_empty(),
                "corrupt: entry {next} of the log does not read, and no peer has it"
            );
            return Ok(false);
        }
        self.give(now_ms, out);
        let Some(r) = self.raft.as_mut().filter(|r| r.has_ready()) else {
            return Ok(false);
        };
        let mut rd = r.ready();
        self.post(rd.take_messages(), out);
        for s in rd.take_read_states() {
            if u64_at(&s.request_ctx, 8) == Some(self.run ^ self.me) {
                out.met
                    .extend(u64_at(&s.request_ctx, 0).map(|id| (id, s.index)));
                if let Some(asked) = u64_at(&s.request_ctx, 24) {
                    self.named(asked, s.index);
                }
                // (it waits no more for that answer: what it may begin is in what this node shows)
                let seq = u64_at(&s.request_ctx, 16);
                self.asking.retain(|a| Some(a.0) != seq);
            }
        }
        for e in rd.take_committed_entries() {
            self.apply(e, out)?;
        }
        let log = self.raft.as_ref().map(|r| &r.raft.raft_log);
        self.lags = log.is_some_and(|l| l.has_next_entries_since(self.applied));
        self.ready = Some(rd);
        Ok(true)
    }

    /// The other half, on the disk as it returns.
    pub fn sync(&mut self, out: &mut Out<R>) -> Result<()> {
        self.hand(out)?;
        self.wait(out)
    }

    /// Whether the loop waits for the round that began: a change of members was applied, and a restart is
    /// to know it; or it is small and alone, and to hand it over costs more than its sync.
    pub fn in_line(&self) -> bool {
        let bytes = |r: &Ready| r.entries().iter().map(|e| e.data.len() as u64).sum::<u64>();
        let small = BESIDE.min(self.cfg.log.segment_size >> 11);
        let is_small = || self.ready.as_ref().is_some_and(|r| bytes(r) < small);
        self.changed || !self.syncing() && is_small()
    }

    /// The other half: what Raft has to keep goes to who writes it (`Wal::hand`).
    pub fn hand(&mut self, out: &mut Out<R>) -> Result<()> {
        let mut rd = self.ready.take().context("a round not begun")?;
        let r = self.raft.as_mut().context("a round of no cell")?;
        let round = self.wal.hand(
            rd.entries(),
            rd.hs(),
            r.raft.raft_log.committed,
            self.changed,
        );
        let (n, msgs) = (rd.number(), rd.take_persisted_messages());
        r.advance_append_async(rd);
        r.advance_apply_to(self.applied);
        self.under_way.push_back((round, n, msgs));
        match std::mem::take(&mut self.changed) {
            true => self.wait(out),
            false => self.told(out),
        }
    }

    /// Returns with all that is under way on the disk, and says what goes by it.
    pub fn wait(&mut self, out: &mut Out<R>) -> Result<()> {
        self.wal.wait()?;
        self.told(out)
    }

    /// Raft hears which rounds are on the disk (rules `told`, `covers`: by their numbers), and what they
    /// say on the strength of that goes out (rules `votes_held`, `appends_held`). An entry is applied, and
    /// so acknowledged, no sooner (rule `applies_held`: Raft's own, `RaftLog::next_entries_since`).
    fn told(&mut self, out: &mut Out<R>) -> Result<()> {
        let done = self.wal.done()?;
        while let Some((_, n, msgs)) = self.under_way.pop_front_if(|w| w.0 <= done) {
            let r = self.raft.as_mut().context("a round of no cell")?;
            r.on_persist_ready(n);
            self.post(msgs, out);
        }
        if self
            .wal
            .store
            .damaged
            .swap(false, std::sync::atomic::Ordering::Relaxed)
        {
            // (a peer behind needs an entry that does not read here)
            let next = r_next(self.raft.as_ref());
            for idx in next {
                if self.wal.store.entry(idx).is_err() {
                    self.restore(&Damaged(idx, vec![]), out);
                }
            }
        }
        Ok(())
    }

    /// What a leader says to its peers while it waits for its disk (rule `at_disk`): that it leads,
    /// as each of its ticks does.
    pub fn still(&self) -> Vec<(u32, Peer)> {
        let Some(r) = self.raft.as_ref().filter(|_| self.leads()) else {
            return vec![];
        };
        let done = Shows {
            done: self.applied,
            all: self.done_by_all(),
            from: self.shows(),
            seen: self.asking.front().map_or(self.barriers, |a| a.0 - 1),
            run: self.run ^ self.me,
        };
        let of = |&to: &u64| {
            let mut m = Message {
                from: self.me,
                to,
                term: r.raft.term,
                ..Message::default()
            };
            m.set_msg_type(MessageType::MsgHeartbeat);
            (
                node_of(to),
                Peer::Raft(Box::new(m), self.says.0, self.says.1, done),
            )
        };
        let c = self.members();
        c.voters
            .iter()
            .filter(|&&id| id != self.me)
            .map(of)
            .collect()
    }

    /// Ops go to whoever leads: in the log here, or to it.
    fn give(&mut self, now_ms: u64, out: &mut Out<R>) {
        let Some(r) = &mut self.raft else { return };
        let (leader, term) = (r.raft.leader_id, r.raft.term);
        // (over no link they would be lost, and the leader and its term the same after)
        if leader == 0 || (leader != self.me && !self.peers.contains_key(&node_of(leader))) {
            return;
        }
        if self.given != (leader, term) {
            // what waits was given to a leader that is one no more, or on a link that broke: it
            // may be in the log or not, and goes again. Its first place decides (rule `decide`)
            self.given = (leader, term);
            self.queue.clear();
            if let Some(k) = &mut self.keys {
                k.leads(r.raft.raft_log.last_index());
            }
            self.noting = Noting::default();
            let mut tags: Vec<u64> = self.waiting.keys().copied().collect();
            tags.sort_unstable();
            // (a delete's second would take what was written after the first, and a command's
            // undo one that came between)
            // (nor is it answered yet, unless by its entry: the first may be on its way still, to one that
            // takes it till its time is over. Rule `given_waits`)
            let (waiting, sent) = (&mut self.waiting, self.sent);
            tags.retain(|tag| {
                let w = waiting.get_mut(tag).expect("it waits");
                w.with = 0;
                !(once(w.kind) && (w.given || *tag < sent))
            });
            (self.own, self.with) = (tags.into(), 0);
            // (before the first write that it takes: what a stream opened by the next look it would keep)
            let said = self.table.left.limits.last().and_then(|l| l.1.logs);
            if leader == self.me && said != self.logs() {
                self.retain(now_ms);
            }
        }
        // (Raft would refuse them, and who sent a peer's gives them no second time. Not before `given` is
        // this leader: what came till then would be thrown away as another's.
        // Rule `kept`)
        if self.hands_over() || self.busy() {
            return;
        }
        // (one of them does not read, and those after it are not given either: nothing is taken till it does)
        let Some(r) = &self.raft else { return };
        let (from, log) = (self.applied + 1, &r.raft.raft_log);
        let all = || {
            let all = log.entries(from, None, raft::GetEntriesContext::empty(false));
            let all = all
                .ok()
                .filter(|v| from + v.len() as u64 > log.last_index())?;
            Some(all.into_iter().map(|e| (e.index, e.data)).collect())
        };
        if leader == self.me && !self.tail.begin(term, &self.cfg.shares, all) {
            return;
        }
        self.enqueue();
        // (what is kept for deletes, and for writes let in before, is not for ones let in on a guess: with
        // those there, the deletes wait as they do)
        self.doubt |= self.guess;
        let (past, since) = match self.doubt {
            true => (0, self.sure),
            false => (self.small(), self.near),
        };
        let (has, unknown, most) = self.rooms(past);
        let mine = self.spare > -(past as i64);
        let shut = leader == self.me && !(mine && has >= most);
        let mut held = vec![];
        let mut queue = std::mem::take(&mut self.queue).into_iter();
        let (mut gave, mut more) = (0, false);
        // (by its clock; one that it has not heard takes none)
        let ahead = self.ahead.get(&node_of(leader)).copied();
        while let Some(mut g) = queue.next() {
            // (the round decides what is late, by this node's clock, before it proposes: nothing else
            // takes from the queue, and what it proposed stays. Rules `at_leader`, `KeptOnceProposed`
            // of `CellLate`)
            if self.mono >= by(&g) {
                g = without(&g, timed);
                if g.len() == op::GROUP_HEAD {
                    continue;
                }
            }
            if leader != self.me {
                // (one that does not know the leader's clock sends it no delete or command, and its
                // appends with no time, as it sent them before they had one)
                let by = match ahead {
                    Some(a) => by(&g).saturating_add_signed(a),
                    None => {
                        g = without(&g, once);
                        u64::MAX
                    }
                };
                if g.len() == op::GROUP_HEAD {
                    continue;
                }
                let ops = Bytes::from(g).slice(op::GROUP_HEAD..);
                out.send.push((node_of(leader), Peer::Ops(by, term, ops)));
                continue;
            }
            if shut && !frees(&g) {
                // (let go of, and who asked is told in time that it is not known; but not for a
                // peer that has yet to say what it has, if it is not away for long)
                match mine && has + unknown >= most && self.ticks - since < AWAY {
                    true => held.push(g),
                    false => self.lets_go(&g),
                }
                continue;
            }
            let cost = g.len() as u64 + READ;
            if gave > 0 && gave + cost > self.a_round() {
                held.push(g);
                held.extend(queue);
                more = true;
                break;
            }
            if self.fits(1, g.len()).is_err() {
                // (one that has no room after a new look at the disk is let go of: who asked is told in
                // time that it is not known. The rest waits for the next look)
                if self.left == self.told {
                    self.lets_go(&g);
                    continue;
                }
                held.push(g);
                held.extend(queue);
                break;
            }
            // (it may be before the last: a guess that was ahead is over with it, rule `stamp_afresh`)
            g[..op::GROUP_HEAD].copy_from_slice(&now_ms.to_le_bytes());
            // (before what is deduplicated: what is refused here is not there to be found)
            let of = self.tail.admit(&self.count, &mut g);
            if let Some(k) = &mut self.keys {
                g = k.without(g, &self.table, self.applied);
            }
            let Some(r) = &mut self.raft else { continue };
            // (refused by one that the cell let go of: they go again to the next that leads)
            gave += cost;
            if r.propose(vec![], g).is_ok() {
                self.tail.logged(r.raft.raft_log.last_index(), of);
            }
            if let Some(k) = &mut self.keys {
                k.logged(r.raft.raft_log.last_index());
            }
        }
        // (what a round leaves waits for no room)
        self.held = !held.is_empty() && !more;
        // (some of it may still wait to be queued: `own`)
        self.doubt &= !held.is_empty() || !self.own.is_empty();
        self.queue = held;
    }

    fn post(&mut self, msgs: Vec<Message>, out: &mut Out<R>) {
        let Some(r) = &self.raft else { return };
        if r.raft.state == StateRole::Leader && self.leads_since.0 != r.raft.term {
            self.leads_since = (r.raft.term, self.mono);
        }
        // (rule `leader_word` of `CellDeleteTerms`: a leader's word, only while it leads)
        let all = match r.raft.state == StateRole::Leader {
            true => self.done_by_all(),
            false => 0,
        };
        let done = self.says_shows(all);
        let Some(r) = &self.raft else { return };
        let (synced, full) = match r.raft.state == StateRole::Leader {
            true => {
                let prs = r.raft.prs();
                let of = |id| prs.get(id).map_or(0, |p| p.matched);
                let on = |(&id, p): (&u64, &raft::Progress)| match self.stands(id) {
                    true => p.matched,
                    false => 0,
                };
                // (every node is a member: one that joins has none of what the others had, and who
                // hears of it from the log would count it, rule `told_new`)
                let all = prs.iter().map(on).min().filter(|_| {
                    let nodes = self.cfg.nodes.iter();
                    nodes.eq(prs
                        .iter()
                        .map(|(&id, _)| node_of(id))
                        .collect::<BTreeSet<_>>()
                        .iter())
                });
                (of(self.me), all.unwrap_or(0))
            }
            false => (0, 0),
        };
        self.says = (synced, full);
        for m in msgs {
            if m.get_msg_type() == MessageType::MsgSnapshot {
                self.snapshots.push((m.to, 4 * ELECTION_TICKS));
            }
            out.send
                .push((node_of(m.to), Peer::Raft(Box::new(m), synced, full, done)));
        }
    }

    fn apply(&mut self, e: Entry, out: &mut Out<R>) -> Result<()> {
        let idx = e.index;
        ensure!(
            idx == self.applied + 1,
            "entry {idx} after {}",
            self.applied
        );
        self.applied = idx;
        self.tail.applied(idx);
        if e.get_entry_type() != EntryType::EntryNormal {
            let r = self.raft.as_mut().context("an entry of no cell")?;
            let cc = crate::peer::change(&e.data)?;
            let conf = r.apply_conf_change(&cc)?;
            self.wal.store.set_conf(conf);
            self.changed = true;
            return Ok(());
        }
        if e.data.is_empty() {
            return Ok(());
        }
        // (small entries take a few times their bytes of a share, and no age frees what is in the open segment)
        let takes = self.count.add(idx, &e.data);
        self.filled += takes.max(e.data.len() as u64);
        let (watched, store) = (&self.watched, &self.wal.store);
        let (waiting, with, node) = (&mut self.waiting, &mut self.with, self.cfg.node);
        let (done, shown) = (&mut out.done, &mut out.shown);
        let (mut keys, mut late) = (self.keys.as_mut(), (0, None));
        let mut show = |s: u32, r: &Rec| {
            let watched = watched.contains(&s);
            if keys.is_none() && !watched {
                return;
            }
            // (one that waited at a gap is in another entry, often with those that waited beside it)
            if r.idx != idx && r.idx != late.0 {
                late = (r.idx, store.entry(r.idx).ok().flatten());
            }
            let b = match r.idx == idx {
                true => Some(e.data.clone()),
                false => late.1.clone(),
            };
            let at = r.off as usize;
            let b = b.map(|b| b.slice(at..at + r.len as usize));
            if let Some((k, b)) = keys.as_mut().zip(b.clone()) {
                k.shown(s, r, b);
            }
            if watched {
                shown.push((s, *r, b));
            }
        };
        let forgot = self.table.forgot;
        if clients(&e.data) {
            self.begun.get_or_insert(self.ticks);
        }
        if self.holds.is_none() && lasts(&e.data) {
            // (no time: a node that catches up is given old ones, and would end a segment for each)
            self.holds = Some((self.ticks, 0));
        }
        let (noted, noting) = (&mut self.noted, self.noting.out.as_ref().map(|o| o.0));
        let freed = &mut self.freed.0;
        let deleted = &mut self.deleted;
        let each = |_: &Table, o: &op::Op, ident, d| {
            if matches!(
                (o.kind, &d),
                (Kind::Delete | Kind::Recorded, Done::Deleted(1..)) | (Kind::Move, _)
            ) {
                *deleted = idx;
            }
            let own = o.origin == 0 && noting == Some(ident);
            *noted += (own && matches!(d, Done::Stored(_) | Done::Waits)) as u64;
            *freed |= match (o.kind, &d) {
                (Kind::Delete | Kind::Recorded, Done::Deleted(floor)) => *floor > 0,
                (Kind::Own, Done::Stored(_)) => e.data[o.at + 8] != 0,
                (Kind::Move, _) => true,
                _ => false,
            };
            if o.origin == node
                && let Some(w) = waiting.remove(&o.tag)
            {
                *with -= w.with;
                done.push(Answer {
                    req: w.req,
                    idx,
                    ident,
                    done: Some(d),
                });
            }
        };
        seg::apply(&mut self.table, idx, &e.data, &mut show, each)?;
        let (s, lid) = self.table.stuck;
        let of = self.table.streams.get(s as usize);
        if self.table.forgot > forgot
            && let Some((s, l)) = of.and_then(|s| Some((s, s.log(lid)?)))
        {
            eprintln!(
                "{} batches forgotten: each waited at a gap till retention came to it, and was never \
                 acknowledged. Their writers send them again, and the batch before them. The last: of {} \
                 by {} in epoch {}, which has all below {}",
                self.table.forgot - forgot,
                s.name,
                l.writer,
                l.epoch,
                l.next
            );
        }
        Ok(())
    }

    /// Whether the log's last segment has held something for a quarter of the age: by the ticks, for a
    /// clock may be set, or by its time, for a node may start again before.
    fn aged(&self, now_ms: u64) -> bool {
        let Some((age, (at, ms))) = self.cfg.retention_ms.zip(self.holds) else {
            return false;
        };
        let age = (age / 4).max(LEAST_AGE);
        (self.ticks - at) as u64 * TICK_MS >= age || (ms > 0 && now_ms.saturating_sub(ms) >= age)
    }

    /// Whether `begin` ends the log's last segment for its age, which it syncs.
    pub fn ends(&self, now_ms: u64) -> bool {
        !self.sealing && self.aged(now_ms) && self.may_seal() && self.wal.may_end()
    }

    fn full(&self) -> bool {
        // (in ticks: a clock may be set)
        let aged = |(ms, at)| (self.ticks - at) as u64 * TICK_MS >= ms;
        let (recs, bytes) = self.cfg.segment;
        self.applied > self.snapped
            && (self.table.fill.took >= recs
                || self.filled >= bytes
                || self.cfg.archive.zip(self.begun).is_some_and(aged)
                || self.table.left.oldest > self.sealed_drop.0
                || self.frees())
    }

    /// Whether what streams keep is written again though the log lets go of nothing: a tenant at its share may
    /// have made room in it, and in a cell where nobody else writes no segment ends that would show it.
    fn frees(&self) -> bool {
        self.freed.0 && self.ticks >= self.freed.1 && self.count.waits()
    }

    /// Ends the segment being filled here. Where is each node's own affair: a segment is where
    /// its index says its entries are, and entries are the same everywhere.
    pub fn cut(&mut self) -> SnapHead {
        let again = self.frees();
        if again {
            // (however often one checkpoints, it costs the disk no more than this)
            let ms = FREED_MS.max(self.segs.old_len() * 1000 / FREED_BYTES);
            self.freed = (false, self.ticks + (ms / TICK_MS) as usize);
        }
        let f = Arc::new(self.table.cut());
        self.segs.sealing(f.clone());
        (self.sealing, self.filled) = (true, 0);
        self.begun = None;
        self.sealed_drop.1 = self.table.left.oldest;
        SnapHead {
            seg: f.seg,
            upto: self.applied,
            term: self.wal.store.term_of(self.applied).unwrap_or(0),
            conf: self.members(),
            old: 0,
            again,
            count: self.count.clone(),
        }
    }

    /// The files of segment `h` are on disk: the log may let go of what they cover (rule
    /// `seal_first`).
    ///
    /// One of its entries does not read: a peer is asked for it, and it is made again (`begin`).
    pub fn sealed(&mut self, h: SnapHead, i: Result<(Index, Option<Old>)>) -> Result<()> {
        let i = match i {
            Err(e) if !self.peers_of().is_empty() && e.is::<Damaged>() => {
                eprintln!("{e}: a peer is asked for it");
                self.unsealed = e.downcast().ok().map(|d| (h, d));
                return Ok(());
            }
            Err(e)
                if e.downcast_ref()
                    .is_some_and(|e: &std::io::Error| e.kind() == ErrorKind::StorageFull) =>
            {
                eprintln!(
                    "no room on the disk for what streams keep of what was dropped: it waits"
                );
                self.crowded = Some((h, self.ticks + CROWDED));
                return Ok(());
            }
            i => i.context("a segment's index")?,
        };
        let snap = seg::name(&self.cfg.dir, "snap", h.seg);
        self.snap = std::fs::metadata(snap).map_or(0, |m| m.len());
        self.count.kept = (i.1.as_ref()).map_or_else(Default::default, |o| o.of.clone());
        self.segs.sealed(i);
        self.indexes = indexes(&self.cfg)?;
        self.sealing = false;
        self.snapped = h.upto;
        self.sealed_drop.0 = self.sealed_drop.1;
        Ok(())
    }

    /// The cell's other nodes.
    fn peers_of(&self) -> Vec<u32> {
        let n = self.cfg.nodes.iter().copied();
        n.filter(|&n| n != self.cfg.node).collect()
    }

    pub fn hard(&self) -> HardState {
        self.wal.store.hard()
    }

    /// Its log's last entry, term first: what a copy must reach. (Of the log's index in memory: an entry
    /// that does not read has its term all the same)
    pub fn newest(&self) -> (u64, u64) {
        let last = self.last();
        (self.wal.store.term_of(last).unwrap_or(0), last)
    }

    /// `cell.json` of this disk in a cell formed of the members it is given, of that line.
    pub fn disk(&self) -> impl FnOnce(Vec<u64>, Vec<u64>) -> Vec<u8> + Send + use<R> {
        let nonce = self.disk.nonce;
        move |formed, line| {
            let d = Disk {
                nonce,
                formed,
                line,
                ..Disk::default()
            };
            d.bytes()
        }
    }
}

/// The bytes on disk of all indexes in the node's directory and its log's.
fn indexes(cfg: &Config) -> Result<u64> {
    let mut sum = 0;
    for dir in [&cfg.dir, &cfg.log.dir] {
        for f in std::fs::read_dir(dir)? {
            let f = f?;
            if f.file_name().to_string_lossy().contains("idx") {
                // (gone since it was listed: retention's)
                sum += f.metadata().map_or(0, |m| m.blocks() * 512);
            }
        }
    }
    Ok(sum)
}

/// Whether entry `b` has an op that is not the cell's own. (Those alone make no segment for the
/// archive: what it stores is one of them, and a quiet cell would never rest)
pub(crate) fn clients(b: &[u8]) -> bool {
    let own = |o: &op::Op| match o.kind {
        Kind::Command => (o.origin, o.tag) == (0, 0),
        k => matches!(
            k,
            Kind::Drop | Kind::Stored | Kind::Indexed | Kind::Again | Kind::Full
        ),
    };
    op::ops(b, op::GROUP_HEAD).is_some_and(|ops| !ops.iter().all(own))
}

/// Whether entry `b` is one that a segment is ended for: a client's, or a drop. (A node that ended its
/// segment later than the leader lets go of nothing by the leader's drop, and is to have another after
/// it. So a quiet cell drops once in its age)
fn lasts(b: &[u8]) -> bool {
    let not = |o: &op::Op| matches!(o.kind, Kind::Stored | Kind::Indexed | Kind::Again);
    op::ops(b, op::GROUP_HEAD).is_some_and(|ops| !ops.iter().all(not))
}

/// The entries the leader's peers are due next: one of them does not read.
fn r_next(r: Option<&RawNode<Store>>) -> Vec<u64> {
    let Some(r) = r else { return vec![] };
    let mut v: Vec<u64> = r.raft.prs().iter().map(|(_, p)| p.next_idx).collect();
    v.sort_unstable();
    v.dedup();
    v
}

impl Default for Disk {
    fn default() -> Disk {
        Disk {
            format: DISK,
            nonce: 0,
            formed: vec![],
            line: vec![],
        }
    }
}

impl Disk {
    /// A line of JSON, and a line with its hash.
    fn bytes(&self) -> Vec<u8> {
        let b = serde_json::to_string(self).expect("JSON");
        let sum = xxhash_rust::xxh3::xxh3_64(b.as_bytes());
        format!("{b}\n{sum:016x}\n").into_bytes()
    }
    fn of(b: &[u8]) -> Result<Disk> {
        let d = b.split(|&b| b == b'\n').next().unwrap_or_default();
        let d: Disk = serde_json::from_slice(d)?;
        ensure!(
            d.format == DISK,
            "a disk of an earlier build (format {}: this one reads only format {DISK}), whose \
             records this one does not read: empty the data directory for the node to join as \
             a new disk",
            d.format
        );
        ensure!(d.bytes() == b, "its hash is another");
        Ok(d)
    }
    fn write(&self, dir: &Path) -> Result<()> {
        let b = self.bytes();
        seg::place(&dir.join("cell.json"), |w| Ok(w.write_all(&b)?), |_| Ok(()))
    }
}

/// How often what streams keep is halved from now on: `kept` bytes are to be between a quarter and
/// half of the cap. (Rule `capped_in_log`.)
fn halved(was: u32, kept: u64, cap: Option<u64>) -> u32 {
    match cap.unwrap_or(u64::MAX) {
        cap if kept > cap / 2 => (was + 1).min(63),
        cap if kept < cap / 4 => was.saturating_sub(1),
        _ => was,
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    /// Why: halved too late, what streams keep takes the log's room; too soon, or never undone,
    /// streams lose what their class promises.
    #[test]
    fn what_is_kept_is_halved_past_half_the_cap_and_no_more_below_a_quarter() {
        let to = |was, kept| halved(was, kept, Some(1000));
        assert_eq!([500, 501, 5000].map(|k| to(3, k)), [3, 4, 4]);
        assert_eq!([0, 249, 250].map(|k| to(3, k)), [2, 2, 3]);
        assert_eq!((to(63, 501), to(0, 0)), (63, 0));
        assert_eq!(halved(3, 1 << 60, None), 2, "nothing to make room in");
    }

    proptest! {
        /// Why: another digit in it makes this node another member, or its cell another set, and
        /// both would vote.
        #[test]
        fn a_damaged_cell_json_is_refused(
            nonce: u32, formed in prop::collection::vec(any::<u64>(), 0..4),
            line in prop::collection::vec(any::<u64>(), 0..3),
            at in any::<prop::sample::Index>(), bit in 0u8..8, cut: bool,
        ) {
            let d = Disk {
                nonce,
                formed,
                line,
                ..Disk::default()
            };
            let mut b = d.bytes();
            let was = Disk::of(&b).unwrap();
            prop_assert_eq!((was.nonce, was.formed, was.line), (d.nonce, d.formed, d.line));
            let i = at.index(b.len());
            match cut {
                true => b.truncate(i),
                false => b[i] ^= 1 << bit,
            }
            prop_assert!(Disk::of(&b).is_err(), "byte {}", i);
        }
    }
}

#[cfg(test)]
mod gaps;
#[cfg(test)]
mod model_cell;
