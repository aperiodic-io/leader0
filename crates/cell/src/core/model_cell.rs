//! Three nodes of this very code, their disks real files, over a network and clocks that a seed
//! drives: messages wait, links break and lose them, nodes stop between sending and syncing,
//! a disk is lost. The invariants are the protocol model's (crates/models/src/cell_log.rs):
//! `OneOrder`, `NoLostAck`, `Copies`, `OneContent`, `NoHole`, `ReadsAcked`.
#[cfg(test)]
mod model_power;

use super::*;
use crate::read::{Batches, Place, View};
use crate::table::{Refusal, Stream};
use crate::wal::{AT_ONCE, READ};
use crate::{archive, bucket};
use leader0_wire::proto::{Batch, LogId};
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use std::collections::{HashMap, HashSet, VecDeque};

#[derive(Clone, Debug, PartialEq)]
enum Req {
    Append {
        stream: String,
        writer: String,
        first: u64,
        ident: u64,
    },
    Delete,
}

struct Node {
    core: Option<Core<Req>>,
    out: Out<Req>,
    down_for: usize,
    /// The segment its other thread writes, and for how long yet.
    seal: Option<(SnapHead, usize)>,
    /// The disks that said to it, in this run, what they are.
    told: HashSet<u64>,
    /// A read begun, and the steps till the rest of it.
    read: Option<(Vec<View>, usize)>,
}

/// The most a node's clock is ahead (`Sim::clock`), in ms.
const SKEW: u64 = 3000;
/// How often a drop by age may come, in ms.
const AGED: u64 = 200;

/// (not by `cp`: a program that is started holds the locks of every test here for a moment)
fn copy_dir(from: &Path, to: &Path) {
    // (of a node that runs, whose log readies a spare segment on a thread of its own and renames it:
    // a file listed may be gone when it is copied. A copy is of the disk at one moment: one in which
    // a file went is made again)
    while !copy_once(from, to) {
        std::fs::remove_dir_all(to).unwrap();
    }
}

fn copy_once(from: &Path, to: &Path) -> bool {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap().map(Result::unwrap) {
        let to = to.join(e.file_name());
        let whole = match e.file_type().unwrap().is_dir() {
            true => copy_once(&e.path(), &to),
            false => match std::fs::copy(e.path(), to) {
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => false,
                r => r.map(|_| true).unwrap(),
            },
        };
        if !whole {
            return false;
        }
    }
    true
}

struct Sim {
    seed: u64,
    /// In some runs a disk takes its time, and the node goes on: what says when each write is there. And
    /// how many nodes stopped with a write under way, one that leads and one that does not.
    lags: Option<StdRng>,
    torn: [usize; 2],
    rng: StdRng,
    dir: tempfile::TempDir,
    nodes: Vec<Node>,
    links: HashMap<(u32, u32), VecDeque<Bytes>>,
    now: u64,
    /// The bytes of each entry, whichever node applied it first.
    order: HashMap<u64, u64>,
    /// Acknowledged: (stream, writer, first) to its identity.
    acked: BTreeMap<(String, String, u64), u64>,
    /// Those that wait at a gap, unanswered: of which node, and in which entry (`Node::settle`).
    waits: Vec<(u32, (String, String, u64), u64)>,
    /// How many of them were answered, once readers saw them.
    late: usize,
    /// The entry each was in, and the furthest any node's retention went.
    at: HashMap<(String, String, u64), u64>,
    dropped: u64,
    /// The entry that showed each batch to readers: it, and all before it, were there.
    placed: HashMap<(String, String, u64), u64>,
    /// When.
    stamps: HashMap<(String, String, u64), u64>,
    /// The newest entry applied, and the latest that a leader's clock said so far.
    newest: (u64, u64),
    /// The entry that holds each batch, and its size.
    sizes: HashMap<(String, String, u64), (u64, u64)>,
    /// How many batches waited at a gap when a drop took their entry (`Table::forget`).
    forgot: usize,
    /// The entry each delete was in, by the number it carries.
    deletes: HashMap<u64, u64>,
    /// Each writer's batches sent, and the first not acknowledged.
    writers: HashMap<(String, String), u64>,
    retains: Option<u64>,
    /// Every stream is tiered (`Op::tier`), and the archive keeps it so long (`remote_retention_ms`).
    tiered: Option<u64>,
    /// Each node's `max_writer_logs_per_stream`.
    caps: [u64; N as usize],
    /// The batches of a segment.
    fill: usize,
    wiped: Option<u32>,
    /// Some disks go back to an older copy of themselves: whose, and what it is to have again.
    rewinds: bool,
    /// `Core::alone` of each.
    alone: usize,
    rewound: Option<(u32, u64)>,
    went_back: usize,
    /// No new requests, once all came together.
    /// Nothing is read. (A read that finds an entry that rotted waits for a peer's in a node,
    /// `Back::Read`: there is no such wait here.)
    unread: bool,
    quiet: bool,
    pub wipes: usize,
    pub copies: usize,
    pub seals: usize,
    pub ends: usize,
    /// Bytes that a stream, or each, keeps, in the log and past the cap, and for how long; how
    /// often these were halved for want of room; the batches read that only that kept, and those
    /// past their age.
    keeps: Option<(&'static str, u64, Option<u64>)>,
    aged: usize,
    halved: u32,
    /// The log's age, and what each stream may have of it; and how often one was refused more
    /// where it was asked, and by the leader.
    age: Option<u64>,
    shares: Arc<Shares>,
    full: [usize; 2],
    segment: u64,
    /// The bytes that a batch has past its name.
    bulk: usize,
    /// The cell has an archive: when a segment ends by its age.
    archive: Option<u64>,
    /// No writer leaves a gap: what waits for one is in every snapshot.
    in_order: bool,
    /// What each last told the others at once, as `Node::tick` does.
    news: HashMap<u32, Vec<bool>>,
    /// The messages with entries that one node sent another.
    counted: Option<(u32, u32)>,
    entries: usize,
    /// Each disk's size, less what other files have of it.
    size: [u64; N as usize],
    /// How often a node that led was to hand it over.
    handed: usize,
    kept: usize,
    /// In some runs: who reads stream `k`, whose events have keys.
    reader: Option<Reader>,
    /// Starts from a snapshot, and from one that knows of retention.
    restarts: (usize, usize),
    /// The newest entry acknowledged; by (node, question), what it was as the node asked for a barrier;
    /// and the answers.
    newest_ack: u64,
    asks: HashMap<(u32, u64), u64>,
    met: usize,
    /// What that was at each time, and how often a node was found that may show what it has.
    acks: BTreeMap<u64, u64>,
    leased: usize,
    /// The newest delete that a node answered, as `Node::answer_deletes` does once all members passed
    /// it (`done_by_all`), and how many were.
    told: u64,
    told_n: usize,
    /// Nodes that take no entry for a while (a full disk), and until when.
    stalled: [u64; N as usize],
    /// A node that hears nothing and is not heard, and until when: what is sent waits on its links.
    off: (u32, u64),
}

const N: u32 = 3;

/// A table that applies the cell's order once, and the keys of the events of stream `k` that it shows.
struct Reader {
    table: Table,
    /// The entries, for a batch that waited at a gap is in an earlier one.
    log: HashMap<u64, Bytes>,
    keys: HashSet<Vec<u8>>,
    /// The writer and epoch whose second batch was sent, and not its first.
    gap: Option<(String, u64)>,
    /// The batches sent, and the deletes.
    sent: u64,
    deletes: u64,
    /// The events left out.
    out: usize,
}

/// The key of a writer's event `first`.
fn key_of(writer: &str, first: u64) -> Vec<u8> {
    let of: u64 = writer.split('-').next().unwrap().parse().unwrap();
    ((of + first) % 4).to_string().into_bytes()
}

impl Reader {
    /// Forgets what it read past entry `last`: a cell formed from one disk has other entries in
    /// those places. Whether it had read any.
    fn rewind(&mut self, last: u64) -> bool {
        let mut old: Vec<_> = std::mem::take(&mut self.log).into_iter().collect();
        old.sort_unstable_by_key(|x| x.0);
        let ahead = old.last().is_some_and(|x| x.0 > last);
        (self.table, self.keys) = (Table::new(1), HashSet::new());
        for (idx, e) in old.into_iter().take_while(|x| x.0 <= last) {
            self.apply(idx, &e);
        }
        ahead
    }

    /// `NoLoss` (the model's `CellDedup`): an event left out has a copy that is shown.
    fn apply(&mut self, idx: u64, e: &Bytes) {
        let keys = std::cell::RefCell::new(&mut self.keys);
        let out = std::cell::Cell::new(0);
        self.log.insert(idx, e.clone());
        let log = &self.log;
        let mut show = |_: u32, r: &Rec| {
            let b = log[&r.idx].slice(r.off as usize..(r.off + r.len) as usize);
            let b = Batch::parse(b).unwrap();
            if b.id.log.stream != "k" {
                return;
            }
            let mut keys = keys.borrow_mut();
            keys.extend(b.keys().flatten().map(<[u8]>::to_vec));
            assert!(
                keys.contains(&key_of(&b.id.log.writer, r.first)),
                "NoLoss: entry {idx}, {}",
                b.id.log.writer
            );
            out.set(out.get() + b.keys().flatten().next().is_none() as usize);
        };
        let gone = |_: &Table, o: &op::Op, _, _| {
            if o.kind == Kind::Delete && &e[o.at + 8..o.at + o.len] == b"k" {
                keys.borrow_mut().clear();
            }
        };
        seg::apply(&mut self.table, idx, e, &mut show, gone).unwrap();
        self.out += out.get();
    }
}

fn hash(e: &Entry) -> u64 {
    xxhash_rust::xxh3::xxh3_64(&e.data) ^ e.term
}

impl Sim {
    fn cfg(&self, n: u32) -> Config {
        let dir = self.dir.path().join(format!("n{n}"));
        std::fs::create_dir_all(&dir).unwrap();
        Config {
            node: n,
            nodes: (0..N).collect(),
            log: leader0_storage::Config {
                segment_size: self.segment,
                // (what is read is read from the disk)
                tail_cache_bytes: 0,
                spares: 0,
                ..leader0_storage::Config::new(dir.join(LOG))
            },
            dir,
            segment: (self.fill, 1 << 30),
            retention_bytes: self.retains,
            retention_ms: self.age,
            shares: self.shares.clone(),
            archive: self.archive,
            remotes: (self.tiered.iter()).map(|&ms| ("*".into(), ms)).collect(),
            keeps: (self.keeps.iter())
                .map(|k| (k.0.into(), Some((k.1, k.2))))
                .collect(),
            retention_interval_ms: AGED,
            waits_ms: 300,
            dedup: self.reader.is_some().then_some(dedup::Window {
                ms: 3000,
                each: 1 << 20,
                all: 1 << 20,
            }),
            max_writer_logs_per_stream: self.caps[n as usize],
        }
    }

    fn new(seed: u64) -> Sim {
        let shm = Path::new("/dev/shm");
        let dir = match shm.is_dir() {
            true => tempfile::tempdir_in(shm).unwrap(),
            false => tempfile::tempdir().unwrap(),
        };
        let mut s = Sim {
            seed,
            lags: None,
            torn: [0; 2],
            rng: StdRng::seed_from_u64(seed),
            dir,
            nodes: vec![],
            links: HashMap::new(),
            now: 1000,
            order: HashMap::new(),
            acked: BTreeMap::new(),
            waits: vec![],
            late: 0,
            at: HashMap::new(),
            dropped: 0,
            placed: HashMap::new(),
            stamps: HashMap::new(),
            newest: (0, 0),
            sizes: HashMap::new(),
            forgot: 0,
            deletes: HashMap::new(),
            writers: HashMap::new(),
            retains: (seed % 2 == 1).then_some(40 << 10),
            tiered: None,
            caps: [LOGS_MAX as u64; N as usize],
            fill: 12,
            wiped: None,
            rewinds: false,
            alone: ALONE,
            rewound: None,
            went_back: 0,
            unread: false,
            quiet: false,
            wipes: 0,
            copies: 0,
            seals: 0,
            ends: 0,
            // (in some runs more than there is room for)
            keeps: (seed % 2 == 1).then_some(match seed % 8 {
                7 => ("*", 30 << 10, None),
                3 => ("s2", 30 << 10, Some(4000)),
                _ => ("s2", 2 << 10, None),
            }),
            halved: 0,
            age: None,
            shares: Arc::default(),
            full: [0; 2],
            segment: 16 << 10,
            bulk: 0,
            aged: 0,
            in_order: false,
            archive: None,
            news: HashMap::new(),
            counted: None,
            entries: 0,
            size: [u64::MAX; N as usize],
            handed: 0,
            kept: 0,
            newest_ack: 0,
            asks: HashMap::new(),
            met: 0,
            reader: (seed % 4 == 2).then(|| Reader {
                table: Table::new(1),
                log: HashMap::new(),
                keys: HashSet::new(),
                gap: None,
                sent: 0,
                deletes: 0,
                out: 0,
            }),
            acks: BTreeMap::new(),
            leased: 0,
            restarts: (0, 0),
            told: 0,
            told_n: 0,
            stalled: [0; N as usize],
            off: (0, 0),
        };
        for _ in 0..N {
            s.nodes.push(Node {
                core: None,
                out: Out::default(),
                down_for: 0,
                seal: None,
                read: None,
                told: HashSet::new(),
            });
        }
        (0..N).for_each(|n| s.start(n));
        s
    }

    fn start(&mut self, n: u32) {
        let mut core = Core::open(self.cfg(n), self.rng.random()).unwrap();
        core.alone = self.alone;
        self.restarts.0 += (core.applied > 0) as usize;
        self.restarts.1 += (core.table.left.oldest > 0) as usize;
        self.nodes[n as usize].core = Some(core);
        self.leased(n);
        self.nodes[n as usize].told.clear();
        // (before it reads its log again: what it says of itself then has no gap either)
        self.seen(n);
        (0..N).filter(|&m| m != n).for_each(|m| self.connect(n, m));
    }

    /// Two nodes that are up say who they are.
    fn connect(&mut self, a: u32, b: u32) {
        for (x, y) in [(a, b), (b, a)] {
            self.links.insert((x, y), VecDeque::new());
        }
        if [a, b]
            .iter()
            .all(|&x| self.nodes[x as usize].core.is_some())
        {
            for (x, y) in [(a, b), (b, a)] {
                let said = Peer::Said(self.core(x).say());
                self.put(x, y, &said);
            }
        }
    }

    fn core(&mut self, n: u32) -> &mut Core<Req> {
        self.nodes[n as usize].core.as_mut().unwrap()
    }

    fn put(&mut self, from: u32, to: u32, p: &Peer) {
        if self.nodes[to as usize].core.is_some() {
            self.links
                .entry((from, to))
                .or_default()
                .push_back(p.encode().concat().into());
        }
    }

    /// What `from` says goes out only once its disk has what it says: a vote (`vote_synced`),
    /// and entries (`synced_only`).
    fn says(&mut self, from: u32, to: u32, p: &Peer) {
        if let Peer::Raft(m, ..) = p
            && self.counted == Some((from, to))
        {
            // (the answer to a question for the lease has its name for an entry)
            let sends = m.get_msg_type() == MessageType::MsgAppend && !m.entries.is_empty();
            self.entries += sends as usize;
        }
        if let Peer::Raft(m, ..) = p {
            let c = self.core(from);
            let (h, last) = (c.hard(), c.last());
            let vote = match m.get_msg_type() {
                MessageType::MsgRequestVote => Some(m.from),
                MessageType::MsgRequestVoteResponse if !m.reject => Some(m.to),
                _ => None,
            };
            if let Some(v) = vote {
                assert!(
                    h.term > m.term || (h.term, h.vote) == (m.term, v),
                    "{h:?} {m:?}"
                );
            }
            if m.get_msg_type() == MessageType::MsgAppendResponse && !m.reject {
                assert!(m.index <= last, "{last} {m:?}");
            }
        }
        self.put(from, to, p);
    }

    fn cut(&mut self, a: u32, b: u32) {
        for (x, y) in [(a, b), (b, a)] {
            self.links.insert((x, y), VecDeque::new());
            if let Some(c) = &mut self.nodes[x as usize].core {
                c.lost(y);
            }
        }
    }

    fn stop(&mut self, n: u32) {
        if let Some(c) = self.nodes[n as usize].core.as_ref().filter(|c| c.syncing()) {
            self.torn[c.leads() as usize] += 1;
        }
        self.nodes[n as usize].read = None;
        // (its files may be there, and the core not have heard)
        if self.nodes[n as usize].seal.is_some() && self.rng.random_bool(0.3) {
            self.seal(n);
        }
        self.nodes[n as usize].seal = None;
        self.nodes[n as usize].core = None;
        self.nodes[n as usize].out = Out::default();
        (0..N).filter(|&m| m != n).for_each(|m| self.cut(n, m));
    }

    /// A tick, whose draw is the seed's (`Core::election`).
    fn tick(&mut self, n: u32, now: u64) {
        let seed = self.seed;
        let c = self.core(n);
        let draw = format!("{seed} {n} {} {}", c.term(), now / 300);
        c.election(xxhash_rust::xxh3::xxh3_64(draw.as_bytes()));
        // (as `Node::tick` does, at one that is cut off too)
        let before = now.saturating_sub(c.cfg.waits_ms);
        let alone = seed.is_multiple_of(3) && c.leader().is_none();
        // (and appends at the same time: a round leaves out one that waited for so long, so its client
        // is told then, CellLate)
        c.expire(
            before,
            if alone {
                now.saturating_sub(30)
            } else {
                before
            },
        );
        c.tick(now);
    }

    fn seal(&mut self, n: u32) {
        let dir = self.cfg(n).dir;
        let node = &mut self.nodes[n as usize];
        let (Some((h, _)), Some(c)) = (node.seal.take(), &mut node.core) else {
            return;
        };
        let (size, beside) = (self.size[n as usize], c.beside());
        let room = |n| leader0_export::disk::du(&dir) + beside + n <= size;
        let i = seg::seal(&dir, (&c.wal.store, &c.segs), &h, &room);
        // (the files made are beside those they take the place of)
        let used = leader0_export::disk::du(&dir);
        assert!(used <= self.size[n as usize], "node {n}: {used}");
        c.sealed(h, i).unwrap();
        self.seals += 1;
    }

    fn flush(&mut self, n: u32) {
        let mut out = std::mem::take(&mut self.nodes[n as usize].out);
        for (to, p) in out.send.drain(..) {
            self.says(n, to, &p);
        }
        // `ReadsAcked` (the model's `CellAsks`)
        for (id, idx) in out.met.drain(..) {
            if id == u64::MAX {
                continue; // (the lease's: `leased` looks at that)
            }
            let had = self.asks[&(n, id)];
            assert!(idx >= had, "node {n}, question {id}: {idx} before {had}");
            self.met += 1;
        }
        for a in out.done.drain(..) {
            let Some(done) = a.done else { continue };
            if matches!(done, Done::Refused(Refusal::Share(_))) {
                self.full[1] += 1; // (its writer has no answer, and sends it again)
                continue;
            }
            self.newest_ack = self.newest_ack.max(a.idx);
            match a.req {
                Req::Delete => {}
                Req::Append {
                    stream,
                    writer,
                    first,
                    ident,
                } => {
                    let l = self.core(n).table.get(&stream);
                    let l = l.and_then(|s| s.log_of(&writer, 1));
                    let held = l.is_some_and(|l| l.held.contains_key(&first));
                    if done == Done::Taken {
                        // an older one, sent again: its index says it is the same (`OneContent`)
                        // (none, while it waits: then the row has it)
                        let at = self.placed.get(&(stream.clone(), writer.clone(), first));
                        let at = at.copied().unwrap_or(u64::MAX);
                        let c = self.core(n);
                        let of = |l: &crate::table::Log| {
                            if *l.writer == *writer {
                                (first, first + 1)
                            } else {
                                (0, 0)
                            }
                        };
                        let v = View::of(&c.table, &stream, of).unwrap();
                        let (mut recs, _) = v.records(&c.segs).unwrap();
                        // (or it waits at a gap)
                        let l = c.table.get(&stream).and_then(|s| s.log_of(&writer, 1));
                        recs.extend(l.iter().flat_map(|l| l.held.values()));
                        let same = crate::read::same(&recs, (first, first + 1), ident);
                        assert_ne!(same, Some(false));
                        // (it was forgotten since, and is sent again: `Node::same`)
                        if same.is_none() && l.is_some_and(|l| first >= l.next) {
                            continue;
                        }
                        // (dropped, or past what its stream keeps: not so if it is still to be stored)
                        let left = &c.table.left;
                        let limited = !left.limits.is_empty() && at <= left.limited_to();
                        assert!(same.is_some() || at < left.oldest || limited);
                        if same.is_none() {
                            // (`Rejected`: it is not there to compare)
                            assert_ne!(at, u64::MAX, "{stream} {writer} {first} never showed");
                            self.goes_on((stream, writer), first);
                            continue;
                        }
                    } else {
                        assert!(
                            matches!(done, Done::Stored(_) | Done::Waits | Done::Duplicate),
                            "{done:?}"
                        );
                    }
                    // `Copies`: a majority's disks have it
                    let copies = self.core(n).copies(a.idx);
                    let (wiped, rewound) = (self.wiped, self.rewound);
                    let told = self.nodes[n as usize].told.clone();
                    let holds = |c: u32| {
                        // (it had it when it said so; once it says it is another disk, no more)
                        let now = self.nodes[c as usize].core.as_ref().map(|c| c.me);
                        if wiped == Some(c) && now.is_none_or(|id| !told.contains(&id)) {
                            return true;
                        }
                        if rewound.is_some_and(|r| r.0 == c) {
                            return true;
                        }
                        let c = self.nodes[c as usize].core.as_ref();
                        c.is_none_or(|c| c.wal.store.synced() >= a.idx)
                    };
                    assert!(
                        copies.iter().all(|&c| holds(c)),
                        "{copies:?} lack {}",
                        a.idx
                    );
                    let key = (stream.clone(), writer.clone(), first);
                    // (rules `at_shown`, `again_too`)
                    match done == Done::Waits || held {
                        true => self.waits.push((n, key, ident)),
                        false => self.ack(key, ident),
                    }
                }
            }
        }
        // (`Node::settle`)
        for (m, k, ident) in std::mem::take(&mut self.waits) {
            let Some(c) = self.nodes[m as usize].core.as_ref().filter(|_| m == n) else {
                self.waits.push((m, k, ident));
                continue;
            };
            let l = c.table.get(&k.0).and_then(|s| s.log_of(&k.1, 1));
            match l.and_then(|l| l.shows(k.2)) {
                Some(true) => {
                    self.late += 1;
                    self.ack(k, ident);
                }
                Some(false) => self.waits.push((m, k, ident)),
                None => {}
            }
        }
        if let Some(h) = out.seal.take() {
            let steps = self.rng.random_range(0..300);
            self.nodes[n as usize].seal = Some((h, steps));
        }
        if let Some(from) = out.copy.take() {
            self.copy(from, n);
        }
    }

    /// `Waits` of `CellHole`: what is acknowledged was shown.
    fn ack(&mut self, k: (String, String, u64), ident: u64) {
        let at = self.placed.get(&k).copied();
        let at = at.unwrap_or_else(|| panic!("{k:?} is acknowledged, and nobody saw it"));
        self.at.insert(k.clone(), at);
        self.goes_on((k.0.clone(), k.1.clone()), k.2);
        let old = self.acked.insert(k, ident);
        assert!(old.is_none_or(|o| o == ident));
    }

    /// Its writer has its answer for `first`, and sends what comes after it.
    fn goes_on(&mut self, writer: (String, String), first: u64) {
        let w = self.writers.get_mut(&writer).unwrap();
        *w = (*w).max(first + 1);
    }

    fn copy(&mut self, from: u32, n: u32) {
        let Some(c) = &self.nodes[from as usize].core else {
            return;
        };
        let mut b = vec![];
        crate::copy::send(&c.cfg.dir, &c.wal.store, c.applied, &c.say(), &mut b).unwrap();
        // (cut short, now and then)
        if self.rng.random_bool(0.2) {
            b.truncate(self.rng.random_range(0..b.len()));
        }
        let cfg = self.cfg(n);
        // (`Node::round`: it is given the vote, and says where this log ends)
        let to = &mut self.nodes[n as usize];
        to.core.as_mut().unwrap().wait(&mut to.out).unwrap();
        self.flush(n);
        let c = self.core(n);
        let (hard, mine, disk) = (c.hard(), c.newest(), c.disk());
        let keep = c.a_step();
        let size = self.size[n as usize];
        let room = |n| leader0_export::disk::du(&cfg.dir) + keep + n <= size;
        let got = crate::copy::receive(&mut &b[..], &cfg.dir, &cfg.log, &hard, mine, disk, &room);
        if got.is_ok() {
            self.copies += 1;
            self.stop(n);
            self.start(n);
        } else {
            // it hears of its peers again, and asks again
            for m in (0..N).filter(|&m| m != n) {
                if self.nodes[m as usize].core.is_some() {
                    let said = Peer::Said(self.core(m).say());
                    self.put(m, n, &said);
                }
            }
        }
    }

    /// Node `n`'s: in some runs each is ahead by its own, node 0 the most.
    fn clock(&self, n: u32) -> u64 {
        let skewed = self.seed % 8 == 3;
        self.now + if skewed { SKEW / (n as u64 + 1) } else { 0 }
    }

    fn round(&mut self, n: u32, crash: bool) {
        let now = self.clock(n);
        let Node {
            core: Some(c), out, ..
        } = &mut self.nodes[n as usize]
        else {
            return;
        };
        c.mono = now;
        let before = c.applied;
        if let Some(l) = &mut self.lags {
            while l.random_bool(0.4) && c.wal.writer.write() {}
        }
        let more = c.begin(now, out).unwrap();
        if !self.shares.none() {
            // `Share` of crates/models/src/cell_share.rs: by the cap nothing goes, whoever leads
            // next, so that what does is past its age. (A log that has yet to let go of what a drop took,
            // here or in the log alone, is larger by that: and only that would go)
            let kept = c.segs.old_len();
            let cap = self.retains.unwrap() - kept;
            let past = c.wal.retire(Some(cap), None);
            let tail =
                (c.applied + 1..=c.wal.store.last()).filter_map(|i| c.wal.store.whole(i).unwrap());
            let drops = tail.flat_map(|e| {
                let ops = op::ops(&e.data, op::GROUP_HEAD).unwrap_or_default();
                let ops = ops.into_iter().filter(|o| o.kind == Kind::Drop);
                let to = move |o: op::Op| {
                    let (to, _): (u64, crate::table::Limits) =
                        serde_json::from_slice(&e.data[o.at..o.at + o.len]).unwrap();
                    to
                };
                ops.map(to).collect::<Vec<_>>()
            });
            let gone = drops.max().unwrap_or(0).max(c.table.left.oldest);
            assert!(
                past.is_none_or(|to| to <= gone),
                "node {n} would drop to {past:?}, past {gone}"
            );
        }
        // (`Held` of `CellSync`: a snapshot of the table is of what the log has after a crash)
        assert!(
            c.applied <= c.wal.store.synced(),
            "node {n} applied what its disk lacks"
        );
        self.dropped = self.dropped.max(c.table.left.oldest);
        let halved = c.table.left.limits.iter().map(|l| l.1.halved);
        self.halved = self.halved.max(halved.max().unwrap_or(0));
        for idx in before + 1..=c.applied {
            let e = c.wal.store.whole(idx).unwrap().unwrap();
            if e.get_entry_type() == EntryType::EntryNormal && idx > self.newest.0 {
                let ms = u64_at(&e.data, 0).unwrap_or(0);
                if let Some(r) = self.reader.as_mut().filter(|_| !e.data.is_empty()) {
                    r.apply(idx, &e.data);
                }
                self.newest = (idx, ms.max(self.newest.1));
            }
            let new = !self.order.contains_key(&idx);
            for o in op::ops(&e.data, op::GROUP_HEAD).unwrap_or_default() {
                if o.kind == Kind::Delete {
                    let by = u64_at(&e.data, o.at).unwrap();
                    let at = *self.deletes.entry(by).or_insert(idx);
                    assert_eq!(at, idx, "delete {by} is in the order twice");
                    continue;
                }
                let body = &e.data[o.at..o.at + o.len];
                if o.kind == Kind::Append
                    && new
                    && let Some(h) = op::Head::of(body)
                {
                    let mut key = (h.stream.to_string(), h.writer.to_string(), h.first);
                    self.sizes
                        .entry(key.clone())
                        .or_insert((idx, body.len() as u64));
                    // (it shows once all before it do, and then all that waited for it)
                    let before = |k: &(String, String, u64)| (k.0.clone(), k.1.clone(), k.2 - 1);
                    while self.sizes.contains_key(&key)
                        && (key.2 == 0 || self.placed.contains_key(&before(&key)))
                    {
                        self.placed.entry(key.clone()).or_insert(idx);
                        self.stamps.entry(key.clone()).or_insert(self.newest.1);
                        key.2 += 1;
                    }
                }
                if o.kind == Kind::Drop && new {
                    let (to, _): (u64, Limits) = serde_json::from_slice(body).unwrap();
                    let had = self.sizes.len();
                    let placed = &self.placed;
                    (self.sizes).retain(|k, x| x.0 >= to || placed.contains_key(k));
                    self.forgot += had - self.sizes.len();
                }
            }
            let h = hash(&e);
            let first = *self.order.entry(idx).or_insert(h);
            assert_eq!(first, h, "OneOrder: entry {idx} of node {n}");
        }
        if more && crash {
            // what goes out before the sync went out; the disk has none of the round
            out.done.clear();
            let send = std::mem::take(&mut out.send);
            for (to, p) in send {
                self.says(n, to, &p);
            }
            let links: Vec<_> = (0..N).map(|m| self.links.get(&(n, m)).cloned()).collect();
            self.stop(n);
            for (m, l) in links.into_iter().enumerate() {
                if let Some(l) = l {
                    self.links.insert((n, m as u32), l);
                }
            }
            return;
        }
        if more {
            let goes_on = (self.lags.as_mut()).is_some_and(|l| l.random_bool(0.8));
            match goes_on {
                true => c.hand(out).unwrap(),
                false => c.sync(out).unwrap(),
            }
        }
        self.flush(n);
    }

    /// A delete that went twice would take what was written after the first.
    fn delete(&mut self, n: u32) {
        let (by, now) = (self.rng.random::<u64>() >> 1, self.clock(n));
        let mut of = b"d";
        if let Some(r) = &mut self.reader {
            of = b"k";
            r.deletes += 1;
        }
        let b = [&by.to_le_bytes()[..], of].concat();
        self.core(n)
            .submit(Kind::Delete, vec![], b.into(), Req::Delete, now);
    }

    /// An event with a key, of a writer of its own. Or two, and the second is sent first.
    fn keyed(&mut self, n: u32) {
        let (key, now) = (self.rng.random_range(0..4u8), self.clock(n));
        let gap = !self.in_order && self.rng.random_bool(0.2);
        let r = self.reader.as_mut().unwrap();
        r.sent += 1;
        let (first, (writer, epoch)) = match r.gap.take() {
            Some(of) => (0, of),
            None => {
                let of = (format!("{key}-{}", r.sent), 1 + r.deletes);
                r.gap = gap.then(|| of.clone());
                (gap as u64, of)
            }
        };
        let e = [(1, &key_of(&writer, first)[..], &b"what it says"[..])];
        let log = LogId {
            stream: "k".into(),
            writer,
            epoch,
        };
        let b = Batch::encode_keyed(&log, first, &e).unwrap();
        self.core(n)
            .submit(Kind::Append, vec![], b, Req::Delete, now);
    }

    fn append(&mut self, n: u32) {
        if self.reader.is_some() && self.rng.random_bool(0.6) {
            return self.keyed(n);
        }
        let (mut s, w) = (self.rng.random_range(0..3), self.rng.random_range(0..2));
        // (the stream that keeps some is idle most of the time in some runs: the cap takes its entries)
        if s == 2 && self.keeps.is_some() && self.seed % 4 == 1 && self.now % 4000 > 500 {
            s = 0;
        }
        let (stream, writer) = (format!("s{s}"), format!("w{w}"));
        // (in order where every stream keeps all: a gap that is never filled ends at 1,024 past it)
        let all = matches!(self.keeps, Some(("*", ..))) || self.in_order;
        // (a writer went on past a batch that waits at a gap, which is no acknowledgement: now and then it goes
        // back to the first that it has no answer for, or most of what follows waits, and few are acknowledged)
        if !all && self.rng.random_bool(0.1) {
            // (not acknowledged, though it may be in the log: its answer was lost. But for what a drop took,
            // which none is owed)
            let lacks = |f: &u64| {
                let k = (stream.clone(), writer.clone(), *f);
                !self.acked.contains_key(&k)
                    && self.placed.get(&k).is_none_or(|&i| i >= self.dropped)
            };
            let first = (0..).find(lacks).unwrap();
            self.writers.insert((stream.clone(), writer.clone()), first);
        }
        let acked = *self
            .writers
            .entry((stream.clone(), writer.clone()))
            .or_default();
        // a window of three batches, sent again at will, to any node
        let first = acked + self.rng.random_range(0..3) * !all as u64;
        self.offer(n, stream, writer, first);
    }

    fn offer(&mut self, n: u32, stream: String, writer: String, first: u64) {
        self.writers
            .entry((stream.clone(), writer.clone()))
            .or_default();
        let log = LogId {
            stream: stream.clone(),
            writer: writer.clone(),
            epoch: 1,
        };
        let what = format!("{stream}{writer}{first}{}", "x".repeat(self.bulk));
        let b = Batch::encode(&log, first, &[(first, what.as_bytes())]).unwrap();
        // (as `Node::put` does)
        if self.core(n).count.over(Kind::Append, &[], &b).is_some() {
            self.full[0] += 1;
            return;
        }
        let (ident, now) = (op::ident(&b), self.clock(n));
        let req = Req::Append {
            stream,
            writer,
            first,
            ident,
        };
        let tier = self.tiered.is_some();
        (self.core(n)).submit_opening(vec![], b, req, now, (false, tier));
    }

    /// What node `n` counts of each stream's is what its log has, and what it keeps past that. (More by
    /// no more than what was counted together, and was dropped in part.)
    fn counted_right(&self, n: u32) {
        let Some(c) = &self.nodes[n as usize].core else {
            return;
        };
        let mut log = Count::default().read(self.shares.clone());
        // (a blank disk was given its first from a peer: what it says of older ones is that peer's)
        for i in c.wal.store.first().max(1)..=c.applied {
            log.add(i, &c.wal.store.whole(i).unwrap().unwrap().data);
        }
        let mut kept = 0;
        for (who, _) in self.shares.all() {
            let (has, is) = (c.count.of(who), log.of(who));
            let old = c.count.kept.get(who).copied().unwrap_or(0);
            assert!(
                (is..=is + (16 << 10)).contains(&(has - old)),
                "{who}: {has} less {old}, and {is}"
            );
            kept += old;
        }
        let old = c.segs.old_len();
        assert!(kept <= old && old < kept + 100, "{kept} is kept, and {old}");
    }

    /// Node `n` asks for a barrier, or once more for one it has no answer to.
    fn ask(&mut self, n: u32, id: u64) {
        self.asks.entry((n, id)).or_insert(self.newest_ack);
        self.core(n).barrier(id);
    }

    fn deliver(&mut self, from: u32, to: u32) {
        if self.now < self.off.1 && (from == self.off.0 || to == self.off.0) {
            return;
        }
        let clock = self.clock(to);
        let Some(b) = self
            .links
            .get_mut(&(from, to))
            .and_then(VecDeque::pop_front)
        else {
            return;
        };
        let Node {
            core: Some(c),
            out,
            told,
            ..
        } = &mut self.nodes[to as usize]
        else {
            return;
        };
        c.mono = clock;
        let p = Peer::decode(&b).unwrap();
        if let Peer::Said(s) = &p {
            told.insert(s.id);
        }
        let came: Vec<u64> = match &p {
            Peer::Ops(_, _, b) => op::ops(b, 0).unwrap().iter().map(|o| o.tag).collect(),
            _ => vec![],
        };
        match c.heard(from, p, out) {
            // (its leader still knows what it had: an operator gives it a new disk)
            Err(e) if e.is::<Short>() && self.rewound.is_some_and(|r| r.0 == to) => {
                self.rewound = None;
                self.wipe(to);
            }
            got => got.unwrap(),
        }
        // (a leader takes no delete or command of a peer that it has given up: rule `takes`)
        if !came.is_empty()
            && let Some(f) = &self.nodes[from as usize].core
        {
            let c = self.nodes[to as usize].core.as_ref().unwrap();
            for g in &c.queue {
                let of = op::ops(g, op::GROUP_HEAD).unwrap().into_iter();
                let mut given_up = of
                    .filter(|o| once(o.kind) && o.origin == from && came.contains(&o.tag))
                    .filter(|o| !f.waiting.contains_key(&o.tag));
                assert!(given_up.next().is_none(), "seed {}: taken late", self.seed);
            }
        }
    }

    fn wipe(&mut self, n: u32) {
        self.stop(n);
        std::fs::remove_dir_all(self.cfg(n).dir).unwrap();
        // (a copy of it is of another disk now)
        let _ = std::fs::remove_dir_all(self.older(n));
        self.wiped = Some(n);
        self.wipes += 1;
        self.nodes[n as usize].down_for = self.rng.random_range(1..15);
    }

    /// Where a copy of node `n`'s disk is.
    fn older(&self, n: u32) -> PathBuf {
        self.cfg(n).dir.with_extension("older")
    }

    fn keep_a_copy(&self, n: u32) {
        let _ = std::fs::remove_dir_all(self.older(n));
        copy_dir(&self.cfg(n).dir, &self.older(n));
    }

    /// Node `n` stops, and its disk is as the copy has it.
    fn rewind(&mut self, n: u32) {
        self.stop(n);
        std::fs::remove_dir_all(self.cfg(n).dir).unwrap();
        copy_dir(&self.older(n), &self.cfg(n).dir);
    }

    /// A tick of every node that is up, once it has all that was sent to it. A pair that is `apart`
    /// hears nothing of each other.
    fn turn(&mut self, apart: &[(u32, u32)]) {
        apart.iter().for_each(|&(a, b)| self.cut(a, b));
        for n in (0..N)
            .filter(|&n| self.nodes[n as usize].core.is_some())
            .collect::<Vec<_>>()
        {
            for m in (0..N).filter(|&m| m != n) {
                while !apart.contains(&(m, n))
                    && !apart.contains(&(n, m))
                    && self.links.get(&(m, n)).is_some_and(|l| !l.is_empty())
                {
                    self.deliver(m, n);
                }
            }
            self.now += 5;
            let now = self.now;
            self.core(n).tick(now);
            self.round(n, false);
            self.seal(n);
        }
    }

    /// Turns until the cell is whole; who leads it.
    fn settle(&mut self) -> u32 {
        loop {
            self.turn(&[]);
            let lead = (0..N).find(|&n| {
                self.nodes[n as usize]
                    .core
                    .as_ref()
                    .is_some_and(|c| c.leads())
            });
            if let Some(l) = lead.filter(|_| self.whole()) {
                return l;
            }
        }
    }

    /// `ShowsNothingOld` of `CellLease`: a node that may show what it has holds all that was
    /// acknowledged before it asked for the lease that it goes by.
    fn leased(&mut self, n: u32) {
        let (now, ack, clock) = (self.now, self.newest_ack, self.clock(n));
        self.acks.insert(now, ack);
        let Some(c) = self.nodes[n as usize].core.as_mut() else {
            return;
        };
        c.mono = clock;
        // (a delete is answered once `done_by_all` reaches it, and the answer stands: `Told`)
        let all = self
            .nodes
            .iter()
            .filter_map(|o| o.core.as_ref().map(Core::done_by_all));
        let all = all.max().unwrap_or(0);
        let told = self.deletes.values().copied().filter(|&d| d <= all).max();
        if let Some(t) = told.filter(|&t| t > self.told) {
            self.told = t;
            self.told_n += 1;
        }
        let c = self.nodes[n as usize].core.as_mut().unwrap();
        if c.fresh() {
            assert!(
                c.applied >= self.told,
                "Told: node {n} shows what it has, of {}, and a delete at {} was answered",
                c.applied,
                self.told
            );
            let asked = c.until() - LEASE - (clock - now);
            let had = self.acks.range(..asked).next_back().map_or(0, |a| *a.1);
            assert!(
                c.applied >= had,
                "node {n}: {} of {had} at {asked}",
                c.applied
            );
            self.leased += 1;
            // (rule `every` of `CellDeleteAck`: what a node says every member applied, one that shows
            // what it has applied too)
            let applied = c.applied;
            for (m, o) in self.nodes.iter().enumerate() {
                let all = o.core.as_ref().map_or(0, Core::done_by_all);
                assert!(
                    all <= applied,
                    "Unseen: node {m} says that all applied {all}, and node {n} shows what it has, of {applied}"
                );
            }
        }
    }

    fn step(&mut self, faults: bool) {
        let n = self.rng.random_range(0..N);
        self.leased(n);
        let m = (n + self.rng.random_range(1..N)) % N;
        let up = self.nodes[n as usize].core.is_some();
        match &mut self.nodes[n as usize].seal {
            Some((_, 0)) => self.seal(n),
            Some((_, left)) => *left -= 1,
            None => {}
        }
        match &mut self.nodes[n as usize].read {
            _ if self.unread => {}
            Some((_, 0)) => self.finish(n),
            Some((_, left)) => *left -= 1,
            None if up && self.rng.random_bool(0.02) => {
                let steps = self.rng.random_range(0..600);
                self.nodes[n as usize].read = Some((self.views(n), steps));
            }
            None => {}
        }
        // a question, or its last again, as `Node::tick` does till it is answered
        if up && self.rng.random_bool(0.03) {
            let last = self.asks.keys().filter(|k| k.0 == n).map(|k| k.1).max();
            let again = last.filter(|_| self.rng.random_bool(0.5));
            let id = again.unwrap_or(self.asks.len() as u64);
            self.ask(n, id);
        }
        match self.rng.random_range(0..1000) {
            0..450 => {
                // (a link carries more than what is said in a tick)
                for _ in 0..self.rng.random_range(1..5) {
                    self.deliver(m, n);
                }
                self.round(n, false);
            }
            450..640 if up => {
                self.now += 5;
                let now = self.clock(n);
                self.tick(n, now);
                let full = self.now < self.stalled[n as usize];
                let list = if full { 0 } else { u64::MAX };
                let (seed, c) = (self.seed, self.core(n));
                // (as `Node::tick` does: a look at the disk, and in half of the runs what waited too long)
                c.has(None, list, 0);
                if seed % 2 == 1 && (now / 5).is_multiple_of(10) {
                    let before = now.saturating_sub(1_000);
                    c.expire(before, before);
                }
                // (a node that is to stop hands the lead over, over and over in some runs)
                if seed % 5 == 2 && (now / 5).is_multiple_of(97) {
                    let to = c.hand_over();
                    self.handed += to as usize;
                }
                self.round(n, false);
            }
            640..650 if up && !self.quiet => {
                self.delete(n);
                self.round(n, false);
            }
            650..850 if up && !self.quiet => {
                self.append(n);
                self.round(n, false);
            }
            850..853 if faults => self.cut(n, m),
            853..857 if faults && up => {
                self.nodes[n as usize].down_for = self.rng.random_range(1..15);
                let mid = self.rng.random();
                if mid {
                    // (a follower too, with what it was just sent. In some runs: the seeds that
                    // tests name found what they did without)
                    for _ in 0..4 * (self.seed % 7 < 2) as u8 {
                        self.deliver(m, n);
                    }
                    // (one whose disk went back may stop at what it is sent: seed 1233)
                    if self.nodes[n as usize].core.is_some() {
                        self.append(n);
                        self.round(n, true);
                    }
                }
                if self.nodes[n as usize].core.is_some() {
                    self.stop(n);
                }
            }
            // a disk is lost: not while another's is not made good
            857..859
                if faults
                    && self.wiped.is_none()
                    && self.rewound.is_none()
                    && !self.acked.is_empty() =>
            {
                self.wipe(n);
            }
            859..861 if self.rewinds && up && self.wiped.is_none() => self.keep_a_copy(n),
            861..863
                if self.rewinds
                    && (self.wiped, self.rewound) == (None, None)
                    && self.older(n).exists() =>
            {
                let cores = self.nodes.iter().filter_map(|n| n.core.as_ref());
                let goal = cores.map(|c| c.last()).max().unwrap_or(0);
                self.rewind(n);
                (self.rewound, self.went_back) = (Some((n, goal)), self.went_back + 1);
                self.nodes[n as usize].down_for = self.rng.random_range(1..15);
            }
            890..900 if !self.unread => self.read(n),
            900..930 => {
                // links that broke are made again
                if self.nodes[n as usize].core.is_some() && self.nodes[m as usize].core.is_some() {
                    let known = self.core(n).peers.contains_key(&m);
                    if !known || !self.core(m).peers.contains_key(&n) {
                        self.cut(n, m);
                        self.connect(n, m);
                    }
                }
            }
            _ => {
                let node = &mut self.nodes[n as usize];
                if node.core.is_none() {
                    node.down_for = node.down_for.saturating_sub(1);
                    if node.down_for == 0 {
                        self.start(n);
                    }
                }
            }
        }
        // (made good once every node has the new disk's id in the lost one's place: a node goes by
        // the members it applied, so with a second disk lost before, the one that lags could
        // neither win nor vote, for good)
        if let Some((n, goal)) = self.rewound
            && (self.nodes[n as usize].core.as_ref()).is_some_and(|c| c.applied >= goal)
        {
            self.rewound = None;
        }
        if let Some(w) = self.wiped
            && let Some(id) = self.nodes[w as usize].core.as_ref().map(|c| c.me)
        {
            let has = |c: &Core<Req>| {
                let m = c.members();
                m.voters.contains(&id) && m.voters_outgoing.is_empty()
            };
            let mut cores = self.nodes.iter().map(|n| n.core.as_ref());
            if cores.all(|c| c.is_some_and(has)) {
                self.wiped = None;
            }
        }
    }

    /// Every request came to an answer: one lost with its leader went again.
    /// Turn `i` of the end: no more requests after a while, and no drop by age when none is due (a
    /// class with an age has one each interval for ever, and a follower hears of each a bit later).
    fn rest(&mut self, i: u64) {
        self.quiet |= i > 2_000 && !self.acked.is_empty();
        if self.quiet && i.is_multiple_of(500) {
            let every = if self.young() { u64::MAX } else { AGED };
            for c in self.nodes.iter_mut().filter_map(|n| n.core.as_mut()) {
                c.cfg.retention_interval_ms = every;
            }
        }
    }

    fn answered(&mut self) -> bool {
        (self.nodes.iter()).all(|n| n.core.as_ref().is_some_and(|c| c.waits().0 == 0))
    }

    /// Every node up, a member under its own id, with all that was acknowledged. (Nodes that stand at one entry
    /// may all be behind: seed 1572.)
    fn whole(&mut self) -> bool {
        let cores: Vec<_> = self.nodes.iter().filter_map(|n| n.core.as_ref()).collect();
        let last = cores.iter().map(|c| c.applied).max().unwrap_or(0);
        cores.len() == N as usize
            && last >= self.newest_ack.max(1)
            && cores.iter().all(|c| {
                let m = c.members();
                c.applied == last
                    && m.voters_outgoing.is_empty()
                    && cores.iter().all(|x| m.voters.contains(&x.me))
            })
    }

    /// Whether its stream keeps it (`Kept`): it is among its newest bytes, and not past its age.
    /// The log has all of a stream in no class.
    fn keeps(&self, k: &(String, String, u64), in_log: bool) -> bool {
        let keeps = self.keeps.filter(|c| ["*", &k.0].contains(&c.0));
        let (Some((_, most, age)), Some(at)) = (keeps, self.placed.get(k)) else {
            return in_log;
        };
        let newer = |x: &(&(String, String, u64), &u64)| x.0.0 == k.0 && x.0 != k && x.1 >= at;
        let sum: u64 = (self.placed.iter().filter(newer))
            .map(|x| self.sizes[x.0].1)
            .sum();
        let halved = if in_log { 0 } else { self.halved };
        sum < most >> halved && age.is_none_or(|ms| self.stamps[k] + ms >= self.now + SKEW)
    }

    /// Whether a batch acknowledged is one that must be read: retention never came near it, or
    /// its stream keeps it, and all before it were acknowledged too.
    fn owed(&self, k: &(String, String, u64)) -> bool {
        let in_log = self.dropped == 0 || self.placed.get(k).is_some_and(|&i| i >= self.dropped);
        self.keeps(k, in_log)
            && (0..k.2).all(|f| self.acked.contains_key(&(k.0.clone(), k.1.clone(), f)))
    }

    fn seen(&mut self, n: u32) -> BTreeMap<(String, String, u64), u64> {
        let views = self.views(n);
        let seen = self.gets(n, views);
        self.kept += (seen.keys().filter(|k| self.placed[k] < self.dropped)).count();
        seen
    }

    /// A read of every stream on node `n`, begun.
    fn views(&self, n: u32) -> Vec<View> {
        let c = self.nodes[n as usize].core.as_ref().unwrap();
        let of = |s| View::of(&c.table, &format!("s{s}"), |l| (l.start, l.next));
        (0..3).filter_map(of).collect()
    }

    /// The rest of it. `NoHole`: past the first batch of a stream that is there, every one of its
    /// batches is, in the order of the log. `ReadsKept`: that first one is no later than the one
    /// the table has by now.
    fn gets(&self, n: u32, views: Vec<View>) -> BTreeMap<(String, String, u64), u64> {
        let c = self.nodes[n as usize].core.as_ref().unwrap();
        let mut seen = BTreeMap::new();
        for v in views {
            let name = v.stream.to_string();
            let ends: HashMap<_, _> = (v.logs.iter())
                .map(|l| (l.writer.to_string(), l.to))
                .collect();
            let at = |w: &str, seq| self.placed[&(name.clone(), w.to_string(), seq)];
            let (recs, _) = v.records(&c.segs).unwrap();
            let at_disk = Place {
                stream: &name,
                segs: &c.segs,
                store: &c.wal.store,
            };
            let (mut got, mut order) = (HashMap::<String, Vec<u64>>::new(), vec![]);
            let mut read = Batches::new(at_disk);
            let row = c.table.get(&name);
            for r in &recs {
                let Some(b) = read.get(r).unwrap() else {
                    // (it went since the read began. The log lets go of whole files, so one before it
                    // may be there: a page ends between them, `read::page`)
                    let there =
                        |s: &Stream| s.log(r.lid).is_some() && c.table.sees(s).has(r.born());
                    assert!(!row.is_some_and(there), "no bytes of {name} {r:?}");
                    (got, order) = (HashMap::new(), vec![]);
                    seen.retain(|k: &(String, String, u64), _| k.0 != name);
                    continue;
                };
                let b = Batch::parse(b).unwrap();
                let (w, seq) = (b.id.log.writer.clone(), b.id.first_seq);
                order.push(at(&w, seq));
                got.entry(w.clone()).or_default().push(seq);
                seen.insert((name.clone(), w, seq), b.ident());
            }
            assert!(order.is_sorted(), "{name} is not in its order: {order:?}");
            let places = got.iter().flat_map(|(w, s)| s.iter().map(|&s| at(w, s)));
            // (and all that is in the log, of a stream that may have it for ever)
            let class = self.keeps.is_some_and(|k| ["*", &name].contains(&k.0));
            let log = if class { u64::MAX } else { c.table.left.oldest };
            let first = places.min().unwrap_or(u64::MAX).min(log);
            for (w, end) in ends {
                let got = got.remove(&w).unwrap_or_default();
                for seq in (0..end).filter(|s| !got.contains(s)) {
                    let at = at(&w, seq);
                    assert!(
                        at <= first,
                        "NoHole: {name} {w} {seq} of entry {at}, past {first}"
                    );
                }
            }
        }
        seen
    }

    /// `AtMost`: whether no node shows a batch long past its age (a leader sees to it, now and then).
    fn young(&mut self) -> bool {
        let Some((s, _, Some(ms))) = self.keeps else {
            return true;
        };
        let old =
            |k: &(String, String, u64), more| k.0 == s && self.stamps[k] + ms + more < self.now;
        // (each clock is at the time or ahead of it)
        self.aged = self.stamps.keys().filter(|k| old(k, 0)).count();
        let shown = |n| self.gets(n, self.views(n)).into_keys();
        let up = (0..N).filter(|&n| self.nodes[n as usize].core.is_some());
        up.flat_map(shown).all(|k| !old(&k, 1000))
    }

    /// `ReadsKept`: a read that began some steps ago gets all that the table has still.
    fn finish(&mut self, n: u32) {
        let Some((views, _)) = self.nodes[n as usize].read.take() else {
            return;
        };
        let to = |v: &View| {
            let of = |l: &crate::read::Want| ((v.stream.to_string(), l.writer.to_string()), l.to);
            v.logs.iter().map(of).collect::<Vec<_>>()
        };
        let to: HashMap<_, _> = views.iter().flat_map(to).collect();
        let (got, now) = (self.gets(n, views), self.seen(n));
        for (k, ident) in now {
            let was = to
                .get(&(k.0.clone(), k.1.clone()))
                .is_some_and(|&to| k.2 < to);
            assert!(!was || got.get(&k) == Some(&ident), "ReadsKept: {k:?}");
        }
    }

    /// `ReadsAcked`: two nodes that may say so tell a reader where the log ends, and what one of
    /// them has holds every batch acknowledged before.
    fn read(&mut self, n: u32) {
        // (any node, however far it is: what it says has no gap)
        if self.nodes[n as usize].core.is_some() {
            self.seen(n);
        }
        let mut ends = vec![];
        for n in 0..N {
            if let Some(c) = &self.nodes[n as usize].core
                && c.may_end(c.last())
            {
                ends.push(n);
            }
        }
        if ends.len() < 2 {
            return;
        }
        self.ends += 1;
        let (a, b) = (self.seen(ends[0]), self.seen(ends[1]));
        // (the past-a-gap ones are held: a reader sees them once the gap fills)
        for (k, ident) in self.acked.clone() {
            let whole = self.owed(&k);
            let got = a.get(&k).or(b.get(&k));
            assert!(
                !whole || got == Some(&ident),
                "{k:?} was acknowledged: {got:?} at {ends:?}"
            );
        }
    }
}

/// What happened, for the test to say that all of it did.
const WHAT: [&str; 19] = [
    "acked",
    "disks lost",
    "copies",
    "segments",
    "ends read",
    "restarts from a snapshot",
    "restarts after retention",
    "read of what streams keep",
    "times halved",
    "past their age",
    "leads handed over",
    "barriers",
    "events left out",
    "batches forgotten at a gap",
    "acknowledged once a gap was filled",
    "leases",
    "stopped as its disk had yet to write",
    "and as it led",
    "checked for loss",
];

fn run(seed: u64, steps: usize) -> [usize; 19] {
    let mut s = Sim::new(seed);
    s.lags = (!seed.is_multiple_of(3)).then(|| StdRng::seed_from_u64(seed ^ 0x1a95));
    for _ in 0..steps {
        s.step(true);
    }
    together(s)
}

/// The faults end: every node comes to hold the same, and all that was acknowledged.
fn together(s: Sim) -> [usize; 19] {
    together_then(s, |_| {})
}

fn together_then(mut s: Sim, then: impl FnOnce(&mut Sim)) -> [usize; 19] {
    let seed = s.seed;
    for i in 0.. {
        assert!(
            i < 60_000,
            "seed {seed}: the cell did not come together: {:?}",
            s.nodes
                .iter()
                .map(|n| n.core.as_ref().map(|c| (
                    c.applied,
                    c.last(),
                    c.leader(),
                    c.term(),
                    c.members(),
                    c.say()
                )))
                .collect::<Vec<_>>()
        );
        s.rest(i);
        s.step(false);
        if i % 500 == 0 && s.whole() && !s.acked.is_empty() && s.answered() && s.young() {
            break;
        }
    }
    let seen: Vec<_> = (0..N).map(|n| s.seen(n)).collect();
    for (n, x) in seen.iter().enumerate() {
        for (k, ident) in &s.acked {
            let whole = s.owed(k);
            assert!(
                !whole || x.get(k) == Some(ident),
                "seed {seed}: node {n} lacks {k:?}"
            );
        }
    }
    eprintln!(
        "OWED {} {}",
        s.acked.keys().filter(|k| s.owed(k)).count(),
        s.acked.len()
    );
    let owed = s.acked.keys().filter(|k| s.owed(k)).count();
    then(&mut s);
    let (snap, kept) = s.restarts;
    [
        s.acked.len(),
        s.wipes,
        s.copies,
        s.seals,
        s.ends,
        snap,
        kept,
        s.kept,
        s.halved as usize,
        s.aged,
        s.handed,
        s.met,
        s.reader.map_or(0, |r| r.out),
        s.forgot,
        s.late,
        s.leased,
        s.torn[0],
        s.torn[1],
        owed,
    ]
}

/// Why: each part is checked alone, and the cell is what they do together: whatever the network,
/// the crashes and a lost disk do, no acknowledged batch is lost and no node differs.
#[test]
fn a_cell_keeps_what_it_acknowledged_through_crashes_cut_links_and_a_lost_disk() {
    let seeds: u64 = std::env::var("CELL_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(96);
    let from: u64 = std::env::var("CELL_FROM")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let next = std::sync::atomic::AtomicU64::new(from);
    let runs = std::sync::Mutex::new(vec![]);
    std::thread::scope(|t| {
        for _ in 0..4 {
            t.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if seed >= from + seeds {
                        break;
                    }
                    let r = std::panic::catch_unwind(|| run(seed, 15_000));
                    let r = r.unwrap_or_else(|e| {
                        eprintln!("seed {seed} failed (CELL_FROM={seed} CELL_SEEDS=1)");
                        std::panic::resume_unwind(e)
                    });
                    runs.lock().unwrap().push(r);
                }
            });
        }
    });
    let runs = runs.into_inner().unwrap();
    let sum: Vec<(_, usize)> = (WHAT.iter().enumerate())
        .map(|(i, w)| (w, runs.iter().map(|r| r[i]).sum()))
        .collect();
    eprintln!("acked and the rest: {sum:?}");
    // (each fault happened, or the run proves nothing of it; and enough was acknowledged for them to lose, and
    // is checked: some 220 and 115 a run; 140 and 33 where writers did not go back. Some 290 a run while an
    // append waited for ever here, which no node does: it is told at its time that nobody knows, CellLate)
    assert!(seeds < 24 || sum.iter().all(|x| x.1 > 0), "{sum:?}");
    let enough = |i: usize, least| sum[i].1 as u64 >= least * seeds;
    assert!(seeds < 24 || enough(0, 200) && enough(18, 100), "{sum:?}");
}

/// One run of seed `seed` with deletes: as `run`, and in some runs a node takes no entry for a while
/// (its disk is full: `Core::has`, told to the others as `Node::tick` does). One at a time, with a while
/// between: with two, no entry commits, no delete is answered, and the run proves nothing. In some runs
/// the links of a node carry nothing for a while, which may be longer than its lease, and then all at once.
fn run_with_deletes(seed: u64, steps: usize) -> [usize; 9] {
    let mut s = Sim::new(seed);
    s.lags = (!seed.is_multiple_of(3)).then(|| StdRng::seed_from_u64(seed ^ 0x1a95));
    let (mut floors, mut full, mut alone) = (0, 0, 0);
    for i in 0..steps {
        let over = s.stalled.iter().all(|&till| till + 300 < s.now);
        if seed.is_multiple_of(2) && over && i.is_multiple_of(400) {
            let n = s.rng.random_range(0..N);
            s.stalled[n as usize] = s.now + s.rng.random_range(100..1_500);
        }
        if seed % 3 == 1 && s.off.1 + 300 < s.now && i.is_multiple_of(400) {
            s.off = (
                s.rng.random_range(0..N),
                s.now + s.rng.random_range(100..3_500),
            );
        }
        let told = s.told_n;
        for n in 0..N {
            let till = s.stalled[n as usize];
            if s.now < till && s.nodes[n as usize].core.is_some() {
                let c = s.core(n);
                c.has(None, 0, 0);
                let p = Peer::Said(c.say());
                (0..N).filter(|&m| m != n).for_each(|m| s.put(n, m, &p));
                floors += s.core(n).floor() as usize;
            }
        }
        if i.is_multiple_of(25) {
            let n = s.rng.random_range(0..N);
            if s.nodes[n as usize].core.is_some() {
                s.delete(n);
            }
        }
        s.step(true);
        full += (s.told_n - told) * s.stalled.iter().any(|&till| s.now < till) as usize;
        alone += (s.told_n - told) * (s.now < s.off.1) as usize;
    }
    let terms = s.nodes.iter().filter_map(|n| n.core.as_ref());
    let terms = terms.map(Core::term).max().unwrap_or(0) as usize;
    let (starts, _) = s.restarts;
    [
        s.told_n, s.leased, terms, starts, s.wipes, s.copies, floors, full, alone,
    ]
}

/// What `run_with_deletes` counts.
const DELETES: [&str; 9] = [
    "deletes answered",
    "looks at a node that shows what it has",
    "terms",
    "starts from a snapshot",
    "disks lost",
    "copies taken",
    "steps of a full node",
    "deletes answered while one was full",
    "deletes answered while one was cut off",
];

/// Why: a delete is answered once every member that may show a reader what it has passed it
/// (`Core::done_by_all`), and the answer stands: from then on no node that shows what it has shows
/// less, whoever leads, whatever restarts, is lost, cut off or takes no entry (`Unseen` of
/// `CellDeleteAck`, and of `CellDeleteTerms` across terms, `CellDeleteQuiet` for a full disk). `CELL_SEEDS`
/// and `CELL_FROM` set the seeds, as for the test above (96 by default).
#[test]
fn no_node_shows_less_than_a_delete_that_was_answered_through_every_fault() {
    let from: u64 = std::env::var("CELL_FROM")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let seeds: u64 = std::env::var("CELL_SEEDS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(96);
    let next = std::sync::atomic::AtomicU64::new(from);
    let runs = std::sync::Mutex::new(vec![]);
    std::thread::scope(|t| {
        for _ in 0..4 {
            t.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                    if seed >= from + seeds {
                        break;
                    }
                    let r = std::panic::catch_unwind(|| run_with_deletes(seed, 6_000));
                    let n = r.unwrap_or_else(|e| {
                        eprintln!("seed {seed} failed (CELL_FROM={seed} CELL_SEEDS=1)");
                        std::panic::resume_unwind(e)
                    });
                    runs.lock().unwrap().push(n);
                }
            });
        }
    });
    let runs = runs.into_inner().unwrap();
    let sum: Vec<(_, usize)> = (DELETES.iter().enumerate())
        .map(|(i, w)| (w, runs.iter().map(|r| r[i]).sum()))
        .collect();
    eprintln!("{sum:?}");
    // (each fault happened, and deletes were answered and looked for, with a node full or cut off too)
    let least = [5, 200, 2, 1, 1, 1, 200, 0, 0];
    let all = sum.iter().all(|x| x.1 > 0);
    let enough = all && (sum.iter().zip(least)).all(|(x, least)| x.1 as u64 >= least * seeds);
    assert!(seeds < 96 || enough, "{sum:?}");
}

/// Why: a tenant is told that its data is stored, and one that writes much must not have it dropped
/// before its age, whoever leads and whatever a leader before left in its log. And who was refused
/// has room again once what it wrote is dropped.
#[test]
fn what_a_stream_wrote_within_its_share_is_there_till_its_age() {
    let mut sum = [0; 4];
    for seed in 0..8 {
        let mut s = Sim::new(seed);
        (0..N).for_each(|n| s.stop(n));
        // (as `Shares::of` has it: less an eighth and two segments)
        (s.segment, s.retains, s.bulk) = (32 << 10, Some(300 << 10), 1000);
        s.age = Some(5000);
        s.keeps = (seed % 2 == 1).then_some(("s1", 4 << 10, None));
        let of = [("s0".to_string(), 64 << 10), ("s1".into(), 70 << 10)];
        s.shares = Arc::new(Shares::new(of.into(), 64 << 10, 8 << 10));
        (0..N).for_each(|n| s.start(n));
        for i in 0..15_000 {
            s.step(true);
            if i % 100 == 0 {
                (0..N).for_each(|n| s.counted_right(n));
            }
        }
        let (full, dropped) = (s.full, s.dropped as usize);
        let got = together(s);
        sum = [
            sum[0] + full[0],
            sum[1] + full[1],
            sum[2] + dropped,
            sum[3] + got[0],
        ];
    }
    eprintln!("refused at once, by the leader, dropped, acknowledged: {sum:?}");
    assert!(sum.iter().all(|&n| n > 0));
}

/// Why: where what is kept is more than half the cap, what every stream keeps was halved, to leave the log its
/// room. With shares that room is the others' already, and one tenant that keeps its whole share would have
/// had the others' limits halved.
#[test]
fn what_a_tenant_keeps_of_its_share_halves_no_other_s() {
    let mut s = Sim::new(1);
    (0..N).for_each(|n| s.stop(n));
    let cap = 512 << 10;
    (s.segment, s.retains, s.bulk) = (32 << 10, Some(cap), 4000);
    (s.age, s.in_order) = (Some(5000), true);
    s.keeps = Some(("s1", 300 << 10, None));
    let of = [("s1".to_string(), 340 << 10)];
    s.shares = Arc::new(Shares::new(of.into(), 44 << 10, 8 << 10));
    (0..N).for_each(|n| s.start(n));
    let mut most = 0;
    // (no delete among what it does)
    for i in 0..12_000 {
        turn(&mut s);
        s.append(i % N);
        for n in 0..N {
            let Some(c) = &s.nodes[n as usize].core else {
                continue;
            };
            most = most.max(c.segs.old_len());
            let limits = &c.table.left.limits;
            assert!(limits.iter().all(|l| l.1.halved == 0));
        }
    }
    assert!(most > cap / 2, "no more than {most} was kept");
}

/// Why: a tenant that asks on at its share leaves refusals in the log. Were they to count for writes, a cell
/// in which nothing is written would send its archive one segment of them after another.
#[test]
fn refusals_alone_are_nothing_for_the_archive() {
    let mut g = vec![0; op::GROUP_HEAD];
    op::put(&mut g, Kind::Full, 0, 1, &[&[0; 9]]);
    assert!(!clients(&g));
    op::put(&mut g, Kind::Claim, 0, 1, &[&[0; 9]]);
    assert!(clients(&g));
}

/// Why: two rules that a random run seldom needs. A disk that came back blank holds nothing of
/// what its node said before (`ack_copies`); and with a copy of a node that lags, it may not say
/// where the log ends (`blank_silent`): with the one it copied, that is two that say so, and
/// neither has a batch that was acknowledged.
#[test]
fn a_disk_that_was_lost_is_no_copy_and_says_no_end() {
    for seed in 0..8 {
        let mut s = Sim::new(seed);
        s.retains = None;
        // (only the nodes of `up` move)
        let go = |s: &mut Sim, up: &[u32], until: &dyn Fn(&mut Sim) -> bool| {
            for i in 0.. {
                assert!(i < 20_000, "seed {seed}: it never came to it");
                for &n in up {
                    for &m in up.iter().filter(|&&m| m != n) {
                        s.deliver(m, n);
                    }
                    s.now += 5;
                    let now = s.now;
                    s.tick(n, now);
                    s.round(n, false);
                }
                if until(s) {
                    return;
                }
            }
        };
        let all = |s: &mut Sim| s.whole() && (0..N).any(|n| s.core(n).leads());
        go(&mut s, &[0, 1, 2], &all);
        let lead = (0..N).find(|&n| s.core(n).leads()).unwrap();
        let (lost, late) = ((lead + 1) % N, (lead + 2) % N);
        // one lags, and what is written then is on the other two
        s.cut(late, lead);
        s.cut(late, lost);
        let before = s.acked.len();
        go(&mut s, &[lead, lost], &|s| {
            s.append(lead);
            s.acked.len() > before + 3
        });
        let at = *s.at.values().max().unwrap();
        assert!(s.core(lead).copies(at).contains(&lost));
        s.stop(lost);
        std::fs::remove_dir_all(s.cfg(lost).dir).unwrap();
        s.wiped = Some(lost);
        s.start(lost);
        // the leader hears of the blank disk
        let said = Peer::Said(s.core(lost).say());
        let Node { core, out, .. } = &mut s.nodes[lead as usize];
        core.as_mut().unwrap().heard(lost, said, out).unwrap();
        assert!(!s.core(lead).copies(at).contains(&lost));
        // (and knows it still once their link broke)
        s.cut(lead, lost);
        assert!(!s.core(lead).copies(at).contains(&lost));
        // the leader stops: the blank one copies the one that lags, and both are asked
        s.stop(lead);
        s.connect(lost, late);
        go(&mut s, &[lost, late], &|s| s.core(lost).applied > 0);
        for _ in 0..50 {
            s.read(lost);
            go(&mut s, &[lost, late], &|_| true);
        }
    }
}

/// Why: a disk that said it synced and did not has a log that ends before what its node told the
/// leader. The node is to say that its files are wrong, not to fall over at each start.
#[test]
fn a_log_that_ends_before_what_the_leader_counts_on_is_said_to() {
    let mut s = Sim::new(0);
    while s.acked.is_empty() {
        s.step(false);
    }
    s.quiet = true; // (with writes on their way one lags nearly always)
    while !(s.whole() && (0..N).any(|n| s.core(n).leads())) {
        s.step(false);
    }
    let lead = (0..N).find(|&n| s.core(n).leads()).unwrap();
    let to = (lead + 1) % N;
    let (from, term) = (s.core(lead).me, s.core(lead).term());
    let Node { core, out, .. } = &mut s.nodes[to as usize];
    let c = core.as_mut().unwrap();
    let ends = c.last();
    let mut says = |term, commit| {
        let mut m = Message {
            to: c.me,
            from,
            term,
            commit,
            ..Message::default()
        };
        m.set_msg_type(MessageType::MsgHeartbeat);
        c.heard(lead, Peer::Raft(Box::new(m), 0, 0, Shows::default()), out)
    };
    says(term + 1, ends).unwrap();
    // (one that led before is not heard)
    says(term, ends + 1).unwrap();
    let e = says(term + 1, ends + 1).unwrap_err();
    assert!(e.is::<Short>(), "{e:#}");
    assert!(e.to_string().starts_with("corrupt: "), "{e:#}");
    // (and a message that Raft takes from no peer is that peer's fault, not this node's: its
    // connection is closed, and the node goes on)
    let mut m = Message {
        to: c.me,
        from,
        term: term + 1,
        ..Message::default()
    };
    m.set_msg_type(MessageType::MsgHup);
    let e = c
        .heard(lead, Peer::Raft(Box::new(m), 0, 0, Shows::default()), out)
        .unwrap_err();
    assert!(
        !e.is::<Short>() && !e.is::<leader0_storage::Error>(),
        "{e:#}"
    );
    assert!(format!("{e:#}").starts_with("a message of a peer"), "{e:#}");
}

/// Why: a node whose disk lost what it told the leader it has says so where it starts, the next
/// heartbeat it takes (`Short`). Raft's leader, when it had lost touch with the node (`Probe`),
/// would take its answer that its log ends sooner and fill it again from there, and the node would
/// run on as if its disk had kept what it synced (rule `keeps_match` of `CellRewind`, damage.feature).
/// Only for a while: a log that is not shorter but other below the commit (a copy put back) no
/// heartbeat ends, and it is filled as before (`ends_first`).
#[test]
fn a_leader_does_not_fill_again_from_below_what_a_node_told_it_it_had() {
    let mut s = Sim::new(0);
    while s.acked.len() < 20 {
        s.step(false);
    }
    s.quiet = true;
    while !(s.whole() && (0..N).any(|n| s.core(n).leads())) {
        s.step(false);
    }
    let lead = (0..N).find(|&n| s.core(n).leads()).unwrap();
    let f = (lead + 1) % N;
    let id = s.core(f).me;
    let Node { core, out, .. } = &mut s.nodes[lead as usize];
    let c = core.as_mut().unwrap();
    let (term, from) = (c.term(), id);
    let r = &mut c.raft.as_mut().unwrap().raft;
    let committed = r.raft_log.committed;
    let pr = r.mut_prs().get_mut(id).unwrap();
    let matched = pr.matched;
    assert!(matched > 2 && committed >= matched, "{matched} {committed}");
    pr.become_probe();
    let hint = matched - 2;
    let hint_term = r.raft_log.term(hint).unwrap();
    let rejects = |c: &mut Core<_>, out: &mut _| {
        let next = c
            .raft
            .as_ref()
            .unwrap()
            .raft
            .prs()
            .get(id)
            .unwrap()
            .next_idx;
        let mut m = Message {
            to: c.me,
            from,
            term,
            index: next - 1,
            reject: true,
            reject_hint: hint,
            log_term: hint_term,
            ..Message::default()
        };
        m.set_msg_type(MessageType::MsgAppendResponse);
        c.heard(f, Peer::Raft(Box::new(m), 0, 0, Shows::default()), out)
            .unwrap();
        let pr = c.raft.as_ref().unwrap().raft.prs().get(id).unwrap();
        (pr.matched, pr.next_idx)
    };
    let (m, next) = rejects(c, out);
    assert_eq!(m, matched);
    assert!(
        next > matched,
        "filled again from {next}, past {matched} it had"
    );
    // (the leader's heartbeat names its match, past the node's end: `Short` there)
    let beat = c
        .raft
        .as_ref()
        .unwrap()
        .raft
        .prs()
        .get(id)
        .unwrap()
        .matched
        .min(committed);
    assert!(beat > hint);
    // (and once its while is over, the node is filled as before)
    for t in 0..crate::core::ELECTION_TICKS as u64 / 3 {
        c.tick(t);
    }
    assert!(c.leads());
    let (_, next) = rejects(c, out);
    assert!(next <= hint + 1, "not filled again: {next}");
}

/// Why: what the leader leaves out is an answer to its appends, in its term, that a peer's log
/// ends before its match and the commit, and only for its while: anything else is Raft's, and a
/// peer that took an append again has its while begun afresh, another peer's going on.
#[test]
fn a_leader_leaves_out_only_a_peer_s_answer_that_it_lost_what_it_had() {
    let mut s = Sim::new(0);
    while s.acked.len() < 20 {
        s.step(false);
    }
    s.quiet = true;
    while !(s.whole() && (0..N).any(|n| s.core(n).leads())) {
        s.step(false);
    }
    let lead = (0..N).find(|&n| s.core(n).leads()).unwrap();
    let (f, g) = (s.core((lead + 1) % N).me, s.core((lead + 2) % N).me);
    let c = s.core(lead);
    let term = c.term();
    let matched = |c: &Core<_>, id| c.raft.as_ref().unwrap().raft.prs().get(id).unwrap().matched;
    let says = |from, kind, term, reject, hint| {
        let mut m = Message {
            from,
            term,
            reject,
            reject_hint: hint,
            ..Message::default()
        };
        m.set_msg_type(kind);
        m
    };
    let lost = |c: &Core<_>, from| {
        says(
            from,
            MessageType::MsgAppendResponse,
            term,
            true,
            matched(c, from) - 2,
        )
    };
    assert!(c.keeps_match(&lost(c, f)));
    // (not an answer to its appends, nor of its term, nor one of a log that ends past the match)
    let mut other = lost(c, g);
    other.set_msg_type(MessageType::MsgHeartbeatResponse);
    assert!(!c.keeps_match(&other));
    let old = says(g, MessageType::MsgAppendResponse, term - 1, true, 0);
    assert!(!c.keeps_match(&old));
    let short = says(g, MessageType::MsgAppendResponse, term, true, matched(c, g));
    assert!(!c.keeps_match(&short));
    assert!(c.keeps_match(&lost(c, g)));
    // (past the while, as Raft has it)
    c.ticks += KEEPS_MATCH;
    assert!(!c.keeps_match(&lost(c, f)));
    assert!(!c.keeps_match(&lost(c, g)));
    // (`f` took an append: its while begins again, `g`'s goes on)
    let took = says(f, MessageType::MsgAppendResponse, term, false, 0);
    assert!(!c.keeps_match(&took));
    assert!(c.keeps_match(&lost(c, f)));
    assert!(!c.keeps_match(&lost(c, g)));
}

/// Why: a node that was behind the log copies a peer's files, and the cell takes writes meanwhile. It
/// then says where its log is, and is to be sent the rest at once: were it a second later, a cell
/// that is written to fast would have dropped that by then, and the node would copy for ever.
#[test]
fn a_node_that_took_a_copy_is_sent_the_rest_at_once() {
    for seed in [1, 3, 5, 9] {
        let mut s = Sim::new(seed);
        // (only the nodes of `up` move)
        let go = |s: &mut Sim, up: &[u32], until: &dyn Fn(&mut Sim) -> bool| {
            for i in 0.. {
                assert!(i < 20_000, "seed {seed}: it never came to it");
                if until(s) {
                    return i;
                }
                for &n in up {
                    for &m in up.iter().filter(|&&m| m != n) {
                        // (as `turn_of`: more than is said in a tick)
                        (0..4).for_each(|_| s.deliver(m, n));
                    }
                    s.now += 5;
                    let now = s.now;
                    s.core(n).tick(now);
                    s.round(n, false);
                    s.seal(n);
                }
            }
            unreachable!()
        };
        let all = |s: &mut Sim| s.whole() && (0..N).any(|n| s.core(n).leads());
        go(&mut s, &[0, 1, 2], &all);
        let lead = (0..N).find(|&n| s.core(n).leads()).unwrap();
        let (with, late) = ((lead + 1) % N, (lead + 2) % N);
        let up = [lead, with];
        s.cut(late, lead);
        s.cut(late, with);
        let end = s.core(late).last();
        go(&mut s, &up, &|s| {
            s.append(lead);
            s.core(lead).wal.store.first() > end + 1
        });
        s.connect(late, lead);
        s.connect(late, with);
        go(&mut s, &[0, 1, 2], &|s| s.copies > 0);
        let had = s.core(late).last();
        go(&mut s, &up, &|s| {
            s.append(lead);
            s.core(lead).applied > had + 3
        });
        let to = s.core(lead).applied;
        let ticks = go(&mut s, &[0, 1, 2], &|s| s.core(late).applied >= to);
        // (an offer of a copy is given up after twice that, with no word of it)
        assert!(
            ticks < 2 * ELECTION_TICKS,
            "seed {seed}: after {ticks} ticks"
        );
        assert_eq!(s.copies, 1, "seed {seed}");
    }
}

/// Why: a leader that reads all that a node lacks before it does anything else says nothing meanwhile.
/// The others take it for dead, and who leads next does the same, till that node has it all: a cell
/// that is well but for a node that was away changes its leader several times a second.
#[test]
fn a_leader_reads_a_little_at_a_time_for_a_node_far_behind() {
    let mut s = Sim::new(2);
    // (what the leader has for the one that was away, in each of its rounds)
    let turn = |s: &mut Sim, up: &[u32], (lead, late): (u32, u32)| {
        let mut sent = 0;
        for &n in up {
            for &m in up.iter().filter(|&&m| m != n) {
                while !s.links[&(m, n)].is_empty() {
                    s.deliver(m, n);
                }
            }
            s.now += 5;
            let now = s.now;
            s.core(n).tick(now);
            s.round(n, false);
            s.seal(n);
            if n == lead {
                let of = |b: &Bytes| match Peer::decode(b).unwrap() {
                    Peer::Raft(m, ..) => m.entries.len(),
                    _ => 0,
                };
                sent = s.links[&(lead, late)].iter().map(of).sum();
            }
        }
        sent
    };
    while !(s.whole() && (0..N).any(|n| s.core(n).leads())) {
        turn(&mut s, &[0, 1, 2], (N, N));
    }
    let lead = (0..N).find(|&n| s.core(n).leads()).unwrap();
    let (with, late) = ((lead + 1) % N, (lead + 2) % N);
    s.cut(late, lead);
    s.cut(late, with);
    let lacks = 3 * AT_ONCE / READ / 2;
    while s.core(lead).last() < s.core(late).last() + lacks {
        s.append(lead);
        turn(&mut s, &[lead, with], (lead, late));
    }
    s.connect(late, lead);
    s.connect(late, with);
    let (to, mut most, mut rounds) = (s.core(lead).applied, 0, 0);
    while s.core(late).applied < to {
        most = most.max(turn(&mut s, &[0, 1, 2], (lead, late)));
        rounds += 1;
        assert!(rounds < 1000, "it stops at {}", s.core(late).applied);
    }
    assert!(
        most > 0 && most as u64 <= AT_ONCE / READ / 2 + 1,
        "{most} at once"
    );
}

/// Why: a leader sends what is new to every peer at once, and reads for each what it lacks before
/// that. What it reads for the first must not be all it reads: the other may be the one that a
/// majority needs.
#[test]
fn a_leader_that_sends_to_all_reads_for_each_that_is_behind() {
    let mut s = Sim::new(2);
    let lead = s.settle();
    let r = s.core(lead).raft.as_mut().unwrap();
    // (as a node's: the simulator's segments are small, and a message is a part of one)
    r.raft.max_msg_size = AT_ONCE;
    for _ in 0..4 * AT_ONCE / READ {
        r.propose(vec![], vec![0; op::GROUP_HEAD]).unwrap();
    }
    // (it is on the leader's disk, and what that allowed is over)
    for _ in 0..12 {
        s.round(lead, false);
        s.seal(lead);
    }
    let others = [(lead + 1) % N, (lead + 2) % N];
    for n in others {
        s.core(lead).stuck(n);
        s.links.get_mut(&(lead, n)).unwrap().clear();
    }
    s.append(lead);
    s.round(lead, false);
    let sent = others.map(|n| {
        let of = |b: &Bytes| match Peer::decode(b).unwrap() {
            Peer::Raft(m, ..) => m.entries.len(),
            _ => 0,
        };
        s.links[&(lead, n)].iter().map(of).sum::<usize>()
    });
    assert!(sent.iter().all(|&n| n > 0), "{sent:?}");
}

/// Why: an op may be more than a round. Left for the next round as the rest is, it would be left by each, and
/// nothing after it would be written.
#[test]
fn an_op_of_more_than_a_round_goes_alone() {
    let mut s = Sim::new(2);
    let lead = s.settle();
    let now = s.now;
    let c = s.core(lead);
    let log = LogId {
        stream: "big".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let b = Batch::encode(&log, 0, &[(0, &[b'x'; 6000])]).unwrap();
    c.submit(Kind::Append, vec![], b, Req::Delete, now);
    // (a round is a segment where that is less than `ROUND`)
    c.cfg.log.segment_size = 4096;
    let was = c.last();
    let mut out = Out::default();
    assert!(c.begin(now, &mut out).unwrap());
    c.sync(&mut out).unwrap();
    assert!(c.queue.is_empty() && c.last() > was);
}

/// Why: what a round leaves goes first in the next, in the order it came: a delete behind a write that did
/// not fit would otherwise take what was written after it.
#[test]
fn what_a_round_leaves_keeps_its_order() {
    let mut s = Sim::new(2);
    let lead = s.settle();
    let now = s.now;
    let c = s.core(lead);
    for i in 0..3 {
        let log = LogId {
            stream: format!("big{i}"),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(0, &[b'x'; 6000])]).unwrap();
        c.submit(Kind::Append, vec![], b, Req::Delete, now);
    }
    let was = c.raft.as_ref().unwrap().raft.raft_log.last_index();
    let mut out = Out::default();
    for _ in 0..10 {
        if c.begin(now, &mut out).unwrap() {
            c.sync(&mut out).unwrap();
        }
    }
    let log = &c.raft.as_ref().unwrap().raft.raft_log;
    let none = raft::GetEntriesContext::empty(false);
    let entries = log.entries(was + 1, None, none).unwrap();
    let ops = |e: &Entry| op::ops(&e.data, op::GROUP_HEAD).unwrap_or_default();
    let tags: Vec<u64> = entries.iter().flat_map(ops).map(|o| o.tag).collect();
    assert_eq!(tags.len(), 3);
    assert!(tags.is_sorted(), "{tags:?}");
    assert!(entries.len() > 1, "one round took all");
}

/// Why: Raft reads all that is committed and not applied each time that it asks for votes. A node that
/// started with much of that would be silent for as long, in every election of a cell without a leader.
#[test]
fn a_node_with_much_to_apply_does_not_ask_to_lead() {
    let mut s = Sim::new(2);
    let lead = s.settle();
    let n = (lead + 1) % N;
    // (no snapshot of it: nobody seals)
    for _ in 0..200 {
        s.append(lead);
        for m in 0..N {
            for from in (0..N).filter(|&f| f != m) {
                while !s.links[&(from, m)].is_empty() {
                    s.deliver(from, m);
                }
            }
            s.round(m, false);
        }
    }
    s.stop(n);
    s.start(n);
    let now = s.now;
    let c = s.core(n);
    let to = c.hard().commit;
    let mut rounds = 0;
    while c.applied < to {
        let mut out = Out::default();
        assert!(c.begin(now, &mut out).unwrap());
        c.sync(&mut out).unwrap();
        assert_eq!(c.reads_to(to), c.applied == to, "{} of {to}", c.applied);
        rounds += 1;
    }
    assert!(rounds > 3, "{rounds} rounds");
}

/// Why: a cell that is written more in a round than a leader reads at once for those behind would
/// never have them back: a node that was away a moment falls behind for good, and copies for ever.
#[test]
fn nodes_that_are_behind_catch_up_however_much_is_written() {
    let mut s = Sim::new(2);
    let turn = |s: &mut Sim, writes: Option<u32>| {
        for n in 0..N {
            for m in (0..N).filter(|&m| m != n) {
                while !s.links[&(m, n)].is_empty() {
                    s.deliver(m, n);
                }
            }
            s.now += 5;
            let now = s.now;
            s.core(n).tick(now);
            if writes == Some(n) {
                let r = s.core(n).raft.as_mut().unwrap();
                for _ in 0..AT_ONCE / READ + 100 {
                    r.propose(vec![], vec![0; op::GROUP_HEAD]).unwrap();
                }
            }
            s.round(n, false);
            s.seal(n);
        }
    };
    while !(s.whole() && (0..N).any(|n| s.core(n).leads())) {
        turn(&mut s, None);
    }
    let lead = (0..N).find(|&n| s.core(n).leads()).unwrap();
    // (what the leader sends from here on is on its disk: both miss some)
    for _ in 0..2 {
        turn(&mut s, Some(lead));
        (0..N).for_each(|n| s.core(lead).stuck(n));
    }
    let far = |s: &mut Sim| {
        let last = s.core(lead).last();
        let r = s.core(lead).raft.as_ref().unwrap();
        let prs = r.raft.prs().iter();
        prs.map(|(_, p)| last - p.matched).max().unwrap()
    };
    for _ in 0..12 {
        turn(&mut s, Some(lead));
    }
    // (two rounds' worth is on its way at any time)
    let (behind, round) = (far(&mut s), AT_ONCE / READ + 100);
    assert!(
        s.core(lead).leads() && behind <= 2 * round,
        "{behind} behind"
    );
}

/// Why: a disk that is put back from a snapshot of its volume has forgotten what its node said. One
/// that goes on from it votes for a leader without a write that it had acknowledged (`NoLostAck` of
/// `CellRewind`): the write is gone from the cell, with every node up.
#[test]
fn a_node_on_an_older_copy_of_its_disk_elects_nobody_who_lacks_what_it_had() {
    let mut s = Sim::new(2);
    let lead = s.settle();
    let (other, old) = ((lead + 1) % N, (lead + 2) % N);
    s.keep_a_copy(old);
    // the leader and the old one's disk have a write, and the other is cut off
    let had = s.acked.len();
    while s.acked.len() == had {
        s.append(lead);
        s.turn(&[(other, lead), (other, old)]);
    }
    let write = s.core(lead).applied;
    // the disk goes back, and its node hears the one that lacks it first
    s.rewind(old);
    s.start(old);
    for _ in 0..100 {
        s.turn(&[(other, lead), (old, lead)]);
    }
    assert!(!s.core(other).leads(), "it leads, and lacks entry {write}");
    s.connect(old, lead);
    s.connect(other, lead);
    for i in 0.. {
        s.turn(&[]);
        if s.whole() && (0..N).any(|n| s.core(n).leads()) && s.core(old).applied >= write {
            break;
        }
        assert!(i < 1000, "the cell does not come back");
    }
    // (that each node applied the same entries is `round`'s to see)
    assert!(!s.core(old).waits_for_peers());
    // it has what it waited for: it says of no node that is away later that something may be lost
    s.turn(&[]);
    assert!(s.core(old).floors.is_empty());
}

/// Why: a reader takes the log's end from two nodes that say they have all there is, and asks no
/// leader. One on an older copy of its disk has all that it knows of: with it, and the one that was cut
/// off, the reader would end before a write that was acknowledged (`EndsAcked` of `CellRewind`).
#[test]
fn a_node_on_an_older_copy_of_its_disk_tells_no_reader_that_it_has_all() {
    let mut s = Sim::new(2);
    // (a copy of when the log was empty: the node knows of nothing that it has yet to apply)
    while !(0..N).all(|n| s.core(n).formed()) {
        s.turn(&[]);
    }
    assert!((0..N).all(|n| s.core(n).last() == 0));
    (0..N).for_each(|n| s.keep_a_copy(n));
    let lead = s.settle();
    let (other, old) = ((lead + 1) % N, (lead + 2) % N);
    let had = s.acked.len();
    while s.acked.len() == had {
        s.append(lead);
        s.turn(&[(other, lead), (other, old)]);
    }
    let write = s.core(lead).applied;
    s.rewind(old);
    s.start(old);
    for i in 0.. {
        let c = s.core(old);
        let (has, says) = (c.applied, c.may_end(c.last()));
        assert!(
            has >= write || !says,
            "all is {has} entries, and {write} were acknowledged"
        );
        if says {
            break;
        }
        assert!(i < 1000, "it never says so");
        // (it hears the one that lacks the write first, and all of them later)
        let apart = [(other, lead), (old, lead)];
        s.turn(&apart[..if i < 100 { 2 } else { 0 }]);
        if i == 100 {
            s.connect(old, lead);
            s.connect(other, lead);
        }
    }
}

/// Why: an emptied node and the one that is left wait for the third, and an operator reads why on
/// both, once.
#[test]
fn a_node_that_waits_on_an_emptied_one_says_why_once() {
    let mut s = Sim::new(2);
    let lead = s.settle();
    let (gone, emptied) = ((lead + 1) % N, (lead + 2) % N);
    assert_eq!(s.core(lead).tells_why(), None);
    s.stop(gone);
    s.wipe(emptied);
    s.start(emptied);
    let mut said = [vec![], vec![]];
    for _ in 0..2000 {
        s.turn(&[]);
        for (i, n) in [lead, emptied].into_iter().enumerate() {
            said[i].extend(s.core(n).tells_why());
        }
    }
    let [by_lead, by_emptied] = said;
    let why = format!("node {emptied}'s data directory was emptied");
    assert!(
        by_lead.len() == 1 && by_lead[0].starts_with(&why),
        "{by_lead:?}"
    );
    assert!(
        by_lead[0].ends_with(&format!("without nodes [{gone}]")),
        "{by_lead:?}"
    );
    assert!(
        by_emptied.len() == 1 && by_emptied[0].contains("waits for a leader"),
        "{by_emptied:?}"
    );
}

/// Why: a node that starts has the others say what they have, for its disk may be an older copy. With
/// one gone for good it would wait for ever, and the cell with it: it goes on after a while (rule
/// `goes_on`), and no sooner. Till then it tells no reader that it has all there is (`tells_late`).
#[test]
fn a_node_waits_a_while_for_one_that_is_gone() {
    let mut s = Sim::new(2);
    let lead = s.settle();
    let (gone, old) = ((lead + 1) % N, (lead + 2) % N);
    s.stop(gone);
    s.stop(old);
    s.start(old);
    let at = s.core(old).applied;
    for i in 1..ALONE {
        s.turn(&[]);
        let c = s.core(old);
        let last = c.last();
        assert!(c.waits_for_peers() && !c.may_end(last), "after {i} ticks");
        assert_eq!((c.applied, c.leader()), (at, None));
        assert!(i < 200 || !s.core(lead).leads());
    }
    let had = s.acked.len();
    for i in 0.. {
        s.turn(&[]);
        if let Some(l) = [lead, old].into_iter().find(|&n| s.core(n).leads()) {
            s.append(l);
        }
        assert!(!s.core(old).waits_for_peers());
        assert_eq!((s.core(old).went_on, s.core(lead).went_on), (1, 0));
        if s.acked.len() > had {
            break;
        }
        assert!(i < 200, "the two that are left do not go on");
    }
}

/// Each node's clock, as the node's loop sets it before a turn (`Node::run`).
fn clocks(s: &mut Sim) {
    for n in 0..N {
        let now = s.clock(n);
        if let Some(c) = s.nodes[n as usize].core.as_mut() {
            c.mono = now;
        }
    }
}

/// Why: a member that is gone holds a delete's answer up (`done_by_all`) for a lease and more, and no
/// longer: by then it shows no reader anything (rule `skips` of `CellDeleteAck`). Without the rule
/// every delete took `SILENT` while a node was down, and a client's own timeout is shorter.
#[test]
fn a_member_that_is_gone_holds_up_what_all_applied_for_a_lease_and_no_longer() {
    // (a lease by a clock 1% slow, told by one 1% fast)
    const { assert!(SILENT >= LEASE + LEASE / 50) };
    let mut s = Sim::new(2);
    let lead = s.settle();
    s.stop((lead + 1) % N);
    let since = s.now;
    let mut held = false;
    while s.now < since + SILENT - 100 {
        s.append(lead);
        s.turn(&[]);
        clocks(&mut s);
        let c = s.core(lead);
        assert!(c.leads());
        held |= c.done_by_all() < c.applied;
    }
    assert!(
        held,
        "what the one that is gone did not apply was said to be applied by all"
    );
    while s.now < since + SILENT + 500 {
        s.turn(&[]);
        clocks(&mut s);
    }
    let c = s.core(lead);
    assert_eq!(
        c.done_by_all(),
        c.applied,
        "the one that is gone holds it up still"
    );
}

/// Why: a member that is heard but applies nothing (its disk is full) holds a delete's answer up only
/// while it may show a reader what it has (`CellDeleteQuiet`): once its lease is over, and every question
/// whose answer could begin one is over, it shows nothing. Without the rule each delete waited `SILENT`
/// while one disk was full, and a client's own timeout is shorter.
#[test]
fn a_member_that_applies_nothing_holds_up_what_all_applied_only_while_it_may_show_it() {
    let mut s = Sim::new(3);
    let lead = s.settle();
    let full = (lead + 1) % N;
    // (at the end of its logs' list: rule `listed`)
    let fill = |s: &mut Sim| {
        let c = s.core(full);
        c.has(None, 0, 0);
        let p = Peer::Said(c.say());
        (0..N)
            .filter(|&m| m != full)
            .for_each(|m| s.put(full, m, &p));
    };
    let since = s.now;
    let mut held = false;
    while s.now < since + LEASE {
        fill(&mut s);
        s.append(lead);
        s.turn(&[]);
        clocks(&mut s);
        let c = s.core(lead);
        held |= c.done_by_all() < c.applied;
    }
    assert!(
        held,
        "what the full one did not apply was said to be applied by all"
    );
    // (the leader still proposes entries of its own, the drops of retention: each is applied by the one
    // that is well a heartbeat or so after it. So wait for a moment with none under way. The full one is
    // entries behind and heard throughout: while it holds this up, there is no such moment)
    let behind = |c: &mut Core<Req>| c.done_by_all() < c.applied;
    while s.now < since + LEASE + 500 || behind(s.core(lead)) && s.now < since + LEASE + 1000 {
        fill(&mut s);
        s.turn(&[]);
        clocks(&mut s);
    }
    let (applied, fresh) = (s.core(full).applied, s.core(full).fresh());
    let c = s.core(lead);
    assert!(
        c.leads() && !fresh && applied < c.applied,
        "{applied} {fresh}"
    );
    assert_eq!(c.done_by_all(), c.applied, "the full one holds it up still");
}

/// Why: a node that takes no entry is behind the next delete, and a lease it began before it filled
/// would have that delete's answer wait it out, longer than a client waits. It drops the lease at
/// once (rule `quiet` of `CellDeleteQuiet`), and none comes back with room.
#[test]
fn a_node_that_takes_no_entry_holds_no_lease() {
    let mut s = Sim::new(3);
    let lead = s.settle();
    let n = (lead + 1) % N;
    while !s.core(n).fresh() {
        s.turn(&[]);
        clocks(&mut s);
    }
    let c = s.core(n);
    c.has(None, 0, 0);
    c.pass();
    assert!(!c.fresh());
    assert_eq!(c.shows(), u64::MAX);
    c.has(None, u64::MAX, 0);
    assert!(!c.floor() && !c.fresh(), "the lease it dropped came back");
}

/// Why: a node that takes no entry passes no answer that names what its log lacks: kept, it would
/// say it may show that (`Core::shows`), and hold every delete up while it waits for it (rule
/// `pending` of `CellDeleteQuiet`). What its log has it may still pass.
#[test]
fn a_node_that_takes_no_entry_lets_go_of_answers_beyond_its_log() {
    let mut s = Sim::new(3);
    let lead = s.settle();
    let n = (lead + 1) % N;
    let c = s.core(n);
    let last = c.last();
    c.named.push_back((c.mono, last + 5));
    c.pass();
    assert_eq!(c.named.len(), 1, "it takes entries: it may yet pass it");
    c.has(None, 0, 0);
    assert!(c.floor());
    c.pass();
    assert!(c.named.is_empty(), "{:?}", c.named);
    assert_eq!(c.shows(), if c.fresh() { c.applied } else { u64::MAX });
}

/// Why: a floor says a delete took effect, and waits till no member shows the stream: for the newest
/// delete a node applied, which no write after it holds up (`Core::deleted`). For all it applied, a
/// cell that is written to answered it no sooner than a client gave up.
#[test]
fn a_node_knows_the_newest_delete_it_applied() {
    let mut s = Sim::new(4);
    let lead = s.settle();
    let at_start = s.core(lead).deleted;
    assert_eq!(at_start, s.core(lead).applied.min(at_start));
    for _ in 0..20 {
        s.append(lead);
        s.turn(&[]);
    }
    let now = s.clock(lead);
    let body = [&7u64.to_le_bytes()[..], b"s0"].concat();
    let c = s.core(lead);
    c.submit(Kind::Delete, vec![], body.into(), Req::Delete, now);
    let before = c.applied;
    for _ in 0..20 {
        s.turn(&[]);
    }
    let c = s.core(lead);
    let at = c.deleted;
    assert!(at > before && at <= c.applied, "{before} {at}");
    for n in (0..N).filter(|&n| n != lead) {
        assert_eq!(s.core(n).deleted, at, "node {n}");
    }
    // (and not by one that deletes nothing, nor by what is written after: no append to that stream is
    // taken now)
    for _ in 0..20 {
        s.delete(lead);
        s.turn(&[]);
    }
    assert_eq!(s.core(lead).deleted, at);
    assert!(s.core(lead).applied > at);
}

/// Why: a new leader counts each member as heard when it began to lead, and no sooner (`post`): it
/// did not hear in its term what a member said before, and the member may hold a lease that an
/// earlier leader gave it meanwhile. A node that only asked for votes leads nothing yet.
#[test]
fn a_leader_counts_its_members_as_heard_from_when_it_leads() {
    let mut s = Sim::new(5);
    let was = s.settle();
    s.stop(was);
    let mut before = s.now;
    for _ in 0..2_000 {
        s.turn(&[]);
        clocks(&mut s);
        let led = (0..N).filter(|&n| n != was).find(|&n| s.core(n).leads());
        if let Some(l) = led {
            let c = s.core(l);
            assert_eq!(c.leads_since.0, c.term());
            assert!(
                c.leads_since.1 >= before,
                "{:?} before {before}",
                c.leads_since
            );
            for n in (0..N).filter(|&n| n != was && n != l) {
                let f = s.core(n);
                assert!(
                    f.leads_since.0 < f.term(),
                    "a follower: {:?}",
                    f.leads_since
                );
            }
            return;
        }
        before = s.now;
    }
    panic!("nobody leads");
}

/// Why: a node that voted for nobody in its term, as far as its disk says, may have done so and
/// forgotten: another that is in that term spends its vote (`vote_spent`). One in an older term does not.
#[test]
fn a_node_that_starts_has_voted_in_the_term_the_others_are_in() {
    let mut s = Sim::new(2);
    let lead = s.settle();
    let (x, old) = ((lead + 1) % N, (lead + 2) % N);
    s.stop(old);
    let id = s.core(x).me;
    for back in [0, 1] {
        let mut c = Core::<Req>::open(s.cfg(old), 1).unwrap();
        c.raft.as_mut().unwrap().raft.vote = 0;
        let said = Said {
            id,
            term: c.hard().term - back,
            formed: c.members().voters,
            speaks: crate::peer::SPEAKS,
            ..Said::default()
        };
        c.heard(x, Peer::Said(said), &mut Out::default()).unwrap();
        let spent = if back == 0 { c.me } else { 0 };
        assert_eq!(c.raft.as_ref().unwrap().raft.vote, spent);
        // (a floor that it has applied as far as is waited for no longer)
        c.floors.insert(x, c.newest_applied());
        c.tick(0);
        assert!(c.floors.is_empty());
    }
}

/// Why: a leader says with each heartbeat how far is committed, by what it counts as this node's. A
/// disk that went back has forgotten some of that, and may hold other entries there (`beats`). What an
/// append says is committed it takes: it has matched the log as far as that.
#[test]
fn a_node_that_lacks_what_it_had_takes_no_commit_from_a_heartbeat() {
    let mut s = Sim::new(2);
    let lead = s.settle();
    let old = (lead + 1) % N;
    // (it has an entry that it was not told is committed)
    s.append(lead);
    s.round(lead, false);
    s.deliver(lead, old);
    s.round(old, false);
    let ids = [lead, (lead + 2) % N].map(|n| s.core(n).me);
    s.stop(old);
    let mut c = Core::<Req>::open(s.cfg(old), 1).unwrap();
    let (end, term) = (c.end(), c.hard().term);
    let had = c.hard().commit;
    assert!(had < end.1, "{had} of {end:?}");
    for (i, id) in ids.into_iter().enumerate() {
        let said = Said {
            id,
            term,
            last: (end.0, end.1 + 1),
            formed: c.members().voters,
            speaks: crate::peer::SPEAKS,
            ..Said::default()
        };
        let from = [lead, (lead + 2) % N][i];
        c.heard(from, Peer::Said(said), &mut Out::default())
            .unwrap();
    }
    assert!(c.lacks(c.end()));
    let mut beat = Message::default();
    beat.set_msg_type(MessageType::MsgHeartbeat);
    (beat.from, beat.to, beat.term, beat.commit) = (ids[0], c.me, term, end.1);
    let committed = |c: &Core<Req>| c.raft.as_ref().unwrap().raft.raft_log.committed;
    c.heard(
        lead,
        Peer::Raft(Box::new(beat.clone()), 0, 0, Shows::default()),
        &mut Out::default(),
    )
    .unwrap();
    assert_eq!(committed(&c), had);
    // an append that matches its last entry is taken at its word
    let mut append = beat.clone();
    append.set_msg_type(MessageType::MsgAppend);
    (append.log_term, append.index) = end;
    c.heard(
        lead,
        Peer::Raft(Box::new(append), 0, 0, Shows::default()),
        &mut Out::default(),
    )
    .unwrap();
    assert_eq!(committed(&c), end.1);
}

/// Why: what a node that starts hears binds it. It may have voted in the term that the others are in
/// (`takes_term`, `vote_spent`), and its log had what the newest of theirs has (`takes_end`), till
/// the one with that log says that it has less (`lets_go`), or is gone for a while (`goes_on`).
#[test]
fn a_node_that_starts_goes_by_what_the_others_say() {
    let mut s = Sim::new(2);
    let lead = s.settle();
    let (x, old) = ((lead + 1) % N, (lead + 2) % N);
    s.stop(old);
    for (more, longer) in [(0, 0), (5, 0), (5, 9)] {
        let ids = [lead, x].map(|n| s.core(n).me);
        let mut c = Core::<Req>::open(s.cfg(old), 1).unwrap();
        let mut out = Out::default();
        let was = c.hard();
        let (term, end) = (was.term + more, c.end());
        assert!(c.waits_for_peers());
        let mut says = |c: &mut Core<Req>, i: usize, last| {
            let (id, term) = (ids[i], term);
            let formed = c.members().voters;
            let said = Said {
                id,
                term,
                last,
                formed,
                speaks: crate::peer::SPEAKS,
                ..Said::default()
            };
            c.heard([lead, x][i], Peer::Said(said), &mut out).unwrap();
        };
        let far = (end.0, end.1 + longer);
        says(&mut c, 0, far);
        assert!(c.waits_for_peers(), "one has not said it");
        says(&mut c, 1, end);
        assert_eq!(c.waits_for_peers(), longer > 0);
        // (a log as long as its own binds it to nothing)
        assert_eq!(c.floors.len(), usize::from(longer > 0));
        // (as far as it knows, it has all there is)
        let (last, applied) = (c.last(), c.applied);
        c.applied = last;
        assert_eq!(c.may_end(last), longer == 0);
        c.applied = applied;
        // a vote in that term is refused, and one in the next goes only to a log as long
        let asks = |c: &mut Core<Req>, term, (log_term, index)| {
            let mut m = Message::default();
            m.set_msg_type(MessageType::MsgRequestVote);
            (m.from, m.to, m.term) = (ids[1], c.me, term);
            (m.log_term, m.index) = (log_term, index);
            // (or it would hold on to its leader)
            m.context = raft::CAMPAIGN_TRANSFER.to_vec().into();
            c.heard(
                x,
                Peer::Raft(Box::new(m), 0, 0, Shows::default()),
                &mut Out::default(),
            )
            .unwrap();
            c.raft.as_ref().unwrap().raft.vote
        };
        let own = if more > 0 { c.me } else { was.vote };
        assert!(own != 0);
        assert_eq!(asks(&mut c, term, far), own);
        assert_eq!(c.term(), term);
        if longer > 0 {
            assert_eq!(asks(&mut c, term + 1, (far.0, far.1 - 1)), own);
            assert_eq!(c.term(), term);
            // it waits for as long as that one is there
            (0..2 * ALONE).for_each(|_| c.tick(0));
            assert!(c.waits_for_peers());
            // (more than before does not bind it: that is new)
            says(&mut c, 0, (far.0, far.1 + 5));
            says(&mut c, 0, (far.0, far.1 - 1));
            assert!(c.lacks((far.0, far.1 - 2)));
            assert!(!c.lacks((far.0, far.1 - 1)));
            // nor is it gone at once, or by several short absences (`counts_away`)
            for _ in 0..3 {
                c.lost(lead);
                (1..ALONE).for_each(|_| c.tick(0));
                assert!(c.waits_for_peers());
                says(&mut c, 0, (far.0, far.1 + 5));
                c.tick(0);
            }
            // (without the other it could not go on: that does not count, `with_another`)
            c.lost(lead);
            c.lost(x);
            (0..2 * ALONE).for_each(|_| c.tick(0));
            assert!(c.waits_for_peers());
            says(&mut c, 1, end);
            (1..ALONE).for_each(|_| c.tick(0));
            assert!(c.waits_for_peers());
            c.tick(0);
            assert!(!c.waits_for_peers());
        }
        assert_eq!(asks(&mut c, term + 1, far), ids[1]);
        // its vote goes out once it is on its disk
        c.begin(0, &mut Out::default()).unwrap();
        c.sync(&mut Out::default()).unwrap();
        assert_eq!((c.hard().term, c.hard().vote), (term + 1, ids[1]));
        // (the next is on this disk as it was)
        drop(c);
    }
}

/// Why: as above, whenever the copy was made and whatever else goes on: links that break, crashes,
/// disks that are lost.
#[test]
fn a_cell_keeps_what_it_acknowledged_though_disks_go_back_to_older_copies() {
    let seeds = std::env::var("CELL_SEEDS").map_or(24, |s| s.parse().unwrap());
    let from = std::env::var("CELL_FROM").map_or(0, |s| s.parse().unwrap());
    let mut back = 0;
    // (209, 249, 719: a node took a heartbeat's commit over entries that its disk had from before,
    // rule `beats`)
    for seed in (from..from + seeds).chain([209, 249, 719, 1233, 1572]) {
        let mut s = Sim::new(seed);
        s.rewinds = true;
        // (nodes are away for less than that: one is up for longer, and hears of it)
        s.alone = 100;
        (0..N).for_each(|n| s.core(n).alone = 300);
        eprintln!("seed {seed}");
        for _ in 0..8_000 {
            s.step(true);
        }
        back += s.went_back;
        together(s);
    }
    assert!(seeds < 24 || back > 20, "{back}");
}

/// Why: with two of three disks gone the third has no majority, for good. An operator may have it go
/// on alone (`form_alone`): then all that is on that disk is still there, acknowledged or not yet
/// known to be; blank disks join it; and a disk of before that comes back neither mixes its log
/// with it nor goes on beside it. The rules are `CellAgain`'s.
#[test]
fn a_cell_goes_on_from_the_one_disk_left() {
    let (mut held, mut late, mut refused, mut ahead) = (0, 0, 0, 0);
    // (286: the first seed seen to fail as the reader was not rewound)
    // (242: the reader is ahead of the disk that is left, which no seed below 32 has)
    let seeds = std::env::var("CELL_SEEDS").map_or(32, |s| s.parse().unwrap());
    for seed in (0..seeds).chain([242, 286]) {
        let mut s = Sim::new(seed);
        for _ in 0..2_000 + seed * 37 % 3_000 {
            s.step(true);
        }
        let left = s.rng.random_range(0..N);
        if s.wiped == Some(left)
            || s.nodes[left as usize]
                .core
                .as_ref()
                .is_none_or(|c| !c.formed())
        {
            continue;
        }
        let known = s.core(left).applied;
        (0..N).for_each(|n| s.stop(n));
        // (what the disk has, whether its node knew that it was committed or not)
        let c = Core::<Req>::open(s.cfg(left), 1).unwrap();
        // (one that led before the others did may have others in the places of theirs)
        let has = |at: &u64| match c.wal.store.whole(*at) {
            Ok(Some(e)) => s.order.get(at).is_none_or(|&h| h == hash(&e)),
            _ => *at <= known,
        };
        let kept: HashSet<u64> = (1..=c.last()).filter(has).collect();
        let last = c.last();
        drop(c);
        if let Some(r) = &mut s.reader {
            ahead += r.rewind(last) as u64;
            s.newest.0 = s.newest.0.min(last);
        }
        // one is lost for good; the other is only away, though the operator says it is lost
        let (lost, away) = ((left + 1) % N, (left + 2) % N);
        std::fs::remove_dir_all(s.cfg(lost).dir).unwrap();
        let aside = s.dir.path().join("aside");
        std::fs::rename(s.cfg(away).dir, &aside).unwrap();
        for again in 0..1 + seed % 2 {
            form_alone(&s.cfg(left), 7 + again, 0).unwrap();
        }
        s.acked
            .retain(|k, _| s.at.get(k).is_some_and(|at| kept.contains(at)));
        held += s.acked.len();
        late += (s.acked.keys()).filter(|k| s.at[*k] > known).count();
        s.order.retain(|at, _| kept.contains(at));
        s.placed.retain(|_, at| kept.contains(at));
        s.sizes.retain(|_, (at, _)| kept.contains(at));
        s.deletes.retain(|_, at| kept.contains(at));
        // (nor is a read owed what went with the other disks)
        s.newest_ack = kept.iter().max().map_or(0, |&at| at.min(s.newest_ack));
        s.asks.clear();
        s.acks.clear();
        s.wiped = None;
        s.start(left);
        let had: BTreeMap<_, _> = {
            let t = &s.core(left).table;
            let logs = t
                .streams
                .iter()
                .flat_map(|s| s.logs.iter().map(move |l| (s, l)));
            logs.map(|(s, l)| ((s.name.to_string(), l.writer.to_string()), l.next))
                .collect()
        };
        for (k, next) in &mut s.writers {
            *next = had.get(k).copied().unwrap_or(0);
        }
        // the one that was away finds its cell's heir, which has none of it
        if std::fs::exists(aside.join("cell.json")).unwrap() {
            std::fs::rename(&aside, s.cfg(away).dir).unwrap();
            let mut old = Core::<Req>::open(s.cfg(away), 2).unwrap();
            if old.formed() {
                let (heir, was) = (Peer::Said(s.core(left).say()), Peer::Said(old.say()));
                let e = old.heard(left, heir, &mut Out::default()).unwrap_err();
                assert!(
                    e.is::<Heir>() && e.to_string().contains("made again"),
                    "{e:#}"
                );
                let e = s
                    .core(left)
                    .heard(away, was, &mut Out::default())
                    .unwrap_err();
                assert!(!e.is::<Heir>(), "{e:#}");
                assert!(!s.core(left).peers.contains_key(&away));
                refused += 1;
            }
            drop(old);
            std::fs::remove_dir_all(s.cfg(away).dir).unwrap();
        }
        together(s);
    }
    assert!(
        held > 500 && late > 0 && refused > 10 && ahead > 0,
        "{held} {late} {refused} {ahead}"
    );
}

/// Why: a follower tells its own clients how many disks have a write, by what the leader said. One
/// that knows of a node's new disk may not count the lost one (rule `told_new`): an append that
/// asked for three copies was acknowledged on two.
#[test]
fn a_follower_counts_no_disk_it_knows_to_be_lost() {
    for seed in [249, 381, 493, 646, 1444, 2158, 3478] {
        run(seed, 15_000);
    }
}

/// Why: a node that applied a disk's replacement may be told to do without the old disk for good. One
/// that started again from a snapshot in the middle of the change, and had not on disk that the
/// rest was committed, asked for the votes of disks that were gone, for ever.
#[test]
fn a_node_that_applied_a_change_of_members_keeps_it() {
    run(1775, 15_000);
}

/// Why: in a cell made again from one disk, that disk is every member till the others join. What
/// it says all members have, a node that has just joined would count on its own blank disk and on
/// that of a third that is no member yet (rule `told_new`).
#[test]
fn a_cell_with_a_node_to_join_says_of_no_entry_that_all_have_it() {
    let (mut s, l) = aged();
    (0..N).for_each(|n| s.stop(n));
    form_alone(&s.cfg(l), 7, 0).unwrap();
    s.start(l);
    for n in (0..N).filter(|&n| n != l) {
        std::fs::remove_dir_all(s.cfg(n).dir).unwrap();
    }
    for _ in 0..2_000 {
        turn_of(&mut s, l);
    }
    let c = s.core(l);
    assert!(c.leads() && c.says.0 > 0);
    assert_eq!(c.says.1, 0);
}

/// Why: an entry that a disk has, and said so, may be acknowledged on that word. A copy of files that
/// end before it takes it back, whether the node knew that it was committed or not (rule
/// `copy_behind`).
#[test]
fn a_node_takes_no_copy_of_less_than_its_log_has() {
    let (mut s, l) = aged();
    let f = (l + 1) % N;
    for _ in 0..500 {
        s.append(l);
        turn(&mut s);
        if s.core(f).last() > s.core(f).applied {
            break;
        }
    }
    let me = s.core(f).me;
    let from = s.core(l).me;
    let c = s.core(f);
    let last = c.last();
    assert!(last > c.applied);
    let term = c.raft.as_ref().unwrap().raft.term;
    let mut offer = |index| {
        let mut m = Message {
            from,
            to: me,
            term,
            ..Message::default()
        };
        m.set_msg_type(MessageType::MsgSnapshot);
        let of = m.mut_snapshot().mut_metadata();
        (of.index, of.term) = (index, term);
        let mut out = Out::default();
        c.heard(l, Peer::Raft(Box::new(m), 0, 0, Shows::default()), &mut out)
            .unwrap();
        out.copy
    };
    // (what is past it, it takes at the second word)
    assert_eq!([offer(last + 9), offer(last + 9)], [None, Some(l)]);
    assert_eq!([offer(last), offer(last)], [None; 2]);
}

/// Why: the same, at each step of the change and with nothing written after it, whose record would
/// say how far the log was committed (rule `change_kept`).
#[test]
fn a_change_of_members_that_was_applied_is_known_to_be_committed_after_a_restart() {
    let (mut s, l) = aged();
    let [n, lost] = [(l + 1) % N, (l + 2) % N];
    s.stop(lost);
    std::fs::remove_dir_all(s.cfg(lost).dir).unwrap();
    s.start(lost);
    // (after a restart it applies the first one again)
    let (mut changes, mut last) = (0, 0);
    for _ in 0..2_000 {
        let before = s.core(n).members();
        turn(&mut s);
        let applied = s.core(n).applied;
        if changes == 2 || s.core(n).members() == before || applied <= last {
            continue;
        }
        (changes, last) = (changes + 1, applied);
        s.stop(n);
        s.start(n);
        let r = &s.core(n).raft.as_ref().unwrap().raft;
        assert!(r.raft_log.committed >= applied);
    }
    assert_eq!(changes, 2);
    assert!(s.core(n).members().voters_outgoing.is_empty());
}

/// Every node once: what came, a tick, a round, and its seal some steps on.
fn turn(s: &mut Sim) {
    (0..N).for_each(|n| turn_of(s, n));
}

fn turn_of(s: &mut Sim, n: u32) {
    // (more than the leader says in a tick: a heartbeat, and what is appended)
    for m in (0..N).filter(|&m| m != n) {
        (0..4).for_each(|_| s.deliver(m, n));
    }
    s.now += 2;
    let now = s.now;
    s.tick(n, now);
    s.round(n, false);
    match &mut s.nodes[n as usize].seal {
        Some((_, 0)) => s.seal(n),
        Some((_, left)) => *left = left.saturating_sub(10),
        None => {}
    }
}

/// Why: a fault that a seed found is looked into by running that seed again.
#[test]
fn a_seed_runs_the_same_again() {
    let run = || {
        let mut s = Sim::new(33);
        (0..3_000).for_each(|i| {
            turn(&mut s);
            s.append(i % N);
        });
        let of = |n| {
            let c = s.core(n);
            (c.term(), c.leads(), c.applied, c.snapped, c.unlinked)
        };
        (0..N).map(of).collect::<Vec<_>>()
    };
    assert_eq!(run(), run());
}

/// Why: one tenant whose audit stream takes nothing, as it moved away or its records are refused,
/// would leave every other tenant's changes with no record for good.
#[test]
fn a_stream_that_takes_no_note_holds_up_no_other_s() {
    use crate::edition::model::{Names, of_the_tests};
    of_the_tests();
    let mut s = Sim::new(0);
    let say = |s: &mut Sim, kind, body: Vec<u8>| {
        let lead = |s: &Sim| {
            let lead = |n: &Node| n.core.as_ref().is_some_and(|c| c.leads());
            s.nodes.iter().position(lead)
        };
        let n = loop {
            s.step(false);
            if let Some(n) = lead(s) {
                break n;
            }
        };
        let now = s.clock(n as u32);
        let c = s.nodes[n].core.as_mut().unwrap();
        let at = c.applied;
        c.submit(kind, vec![], body.into(), Req::Delete, now);
        for _ in 0..400 {
            s.step(false);
        }
        assert!(s.core(n as u32).applied > at);
    };
    // `away/s` is of a tenant that is served elsewhere, and `low`'s floor is above the notes' epoch
    let fence = crate::mv::Move {
        tenant: "away".into(),
        prefixes: vec!["away/".into()],
        token: 1,
        step: crate::mv::Step::Fence,
    };
    say(&mut s, Kind::Move, serde_json::to_vec(&fence).unwrap());
    let log = leader0_wire::proto::LogId {
        stream: "low".into(),
        writer: "w".into(),
        epoch: 9,
    };
    let b = leader0_wire::proto::Batch::encode(&log, 0, &[(0, b"x")]).unwrap();
    say(&mut s, Kind::Append, b.to_vec());
    let mut delete = u64::MAX.to_le_bytes().to_vec();
    delete.extend(b"low");
    say(&mut s, Kind::Delete, delete);
    for name in [
        "note:low#1",
        "note:away/s#1",
        "note:a#1",
        "note:low#2",
        "note:a#2",
        "note:b#1",
    ] {
        say(&mut s, Kind::Command, name.into());
    }
    let wrote = |s: &mut Sim, n| {
        let e = &s.core(n).table.edition;
        let e = e.any().downcast_ref::<Names>().unwrap();
        ["low", "away/s", "a", "b"].map(|s| e.wrote_to(s))
    };
    let mut steps = 0;
    while (0..N).any(|n| wrote(&mut s, n) != [0, 0, 2, 1]) {
        assert!(steps < 200_000, "{:?}", wrote(&mut s, 0));
        s.step(false);
        steps += 1;
    }
    // (the one that is refused is asked for again, and does no harm)
    for _ in 0..5_000 {
        s.step(false);
    }
    assert_eq!(wrote(&mut s, 0), [0, 0, 2, 1]);
    eprintln!("{steps} steps, {} ticks", s.core(0).ticks);
}

/// Why: a note that is refused is an entry in the log each time it is tried. Tried at every tick it
/// fills the log of a cell that nobody writes to, and never again, it is not there when its stream
/// takes it. What the others wait for it is once, and not for each of them.
#[test]
fn a_note_that_is_refused_is_tried_once_in_a_while() {
    use crate::edition::model::{Names, of_the_tests};
    of_the_tests();
    let (mut s, l, _) = Sim::led(0);
    let say = |s: &mut Sim, kind, body: Vec<u8>| {
        let now = s.clock(l);
        s.core(l)
            .submit(kind, vec![], body.into(), Req::Delete, now);
    };
    // (the floor of `low` is above the notes' epoch)
    let log = LogId {
        stream: "low".into(),
        writer: "w".into(),
        epoch: 9,
    };
    let b = Batch::encode(&log, 0, &[(0, b"x")]).unwrap();
    say(&mut s, Kind::Append, b.to_vec());
    let mut delete = u64::MAX.to_le_bytes().to_vec();
    delete.extend(b"low");
    say(&mut s, Kind::Delete, delete);
    for name in ["note:low", "note:a", "note:b"] {
        say(&mut s, Kind::Command, name.into());
    }
    let beats = |s: &mut Sim, n: usize| {
        (0..n).for_each(|_| s.beat(&[0, 1, 2]));
        let c = s.core(l);
        let e = c.table.edition.any().downcast_ref::<Names>().unwrap();
        let wrote = ["low", "a", "b"].map(|s| e.wrote_to(s));
        (wrote, c.applied, c.noted)
    };
    let (wrote, at, _) = beats(&mut s, 10);
    assert_eq!(wrote, [0, 0, 0]);
    // (one try, and it is waited for)
    assert_eq!(beats(&mut s, NOTE - 20), ([0, 0, 0], at, 0));
    // (then the others', one after the other)
    assert_eq!(beats(&mut s, 30), ([0, 1, 1], at + 2, 2));
    // (and it is tried again, and waited for, in turn)
    assert_eq!(beats(&mut s, 4 * NOTE), ([0, 1, 1], at + 4, 2));
}

/// Why: once retention took the disks' copy, the bucket's is the only one. So nothing goes from any
/// disk, nor past what its stream keeps, before the log says that it is stored, whoever leads, and a run gives all that readers saw
/// of it, though the segments' files are made anew while it is read.
#[test]
fn nothing_is_dropped_that_the_archive_has_not() {
    let (mut runs, mut gone, mut late, mut there) = (0, 0, 0, 0);
    for seed in 0..24 {
        let mut s = Sim::new(seed);
        // (half of them drop as soon as they may)
        s.retains = Some(if seed % 2 == 0 { 20 << 10 } else { 60 << 10 });
        s.archive = Some(400);
        if seed % 4 == 1 {
            // (much less than comes between two runs)
            s.keeps = Some(("*", 200, None));
        }
        for n in 0..N {
            s.stop(n);
            s.start(n);
        }
        let dir = tempfile::tempdir().unwrap();
        let url = format!("file://{}", dir.path().display());
        let cfg = serde_json::from_value(serde_json::json!({ "url": url })).unwrap();
        let put = bucket::archive(&cfg).unwrap();
        let mut stored = 0;
        // (each node has one on its way, as `Node` does: one that led goes on with its own)
        let mut on: [Option<(archive::Sealed, usize)>; N as usize] = Default::default();
        for i in 0..8_000 {
            s.step(i < 6_000);
            // (of all that any node ever had applied, as `dropped` is)
            let of = s.nodes.iter().flat_map(|n| &n.core);
            stored = of.map(|c| c.table.left.stored).fold(stored, u64::max);
            let dropped = s.dropped;
            assert!(dropped <= stored + 1, "seed {seed}: {dropped} of {stored}");
            let n = s.rng.random_range(0..N);
            match on[n as usize].take() {
                None => {
                    let of = s.nodes[n as usize].core.as_mut().and_then(|c| c.to_store());
                    // (some take so long that the next leader has stored the same before)
                    let most = if s.rng.random_bool(0.2) { 600 } else { 60 };
                    let wait = s.rng.random_range(0..most);
                    on[n as usize] = of.map(|r| (r, wait));
                }
                Some((r, 0)) => {
                    // (the one that was asked may have been stopped since, with its files wiped)
                    let Ok(crate::archive::Put { last: upto, .. }) = put(&r) else {
                        continue;
                    };
                    runs += 1;
                    late += (upto + 1 < stored) as usize;
                    if let Some(c) = &mut s.nodes[n as usize].core {
                        c.stored(r.first, upto);
                    }
                }
                Some((r, w)) => on[n as usize] = Some((r, w - 1)),
            }
        }
        let dropped = s.dropped;
        gone += (dropped > 0) as usize;
        let (state, all) = bucket::read(&cfg).unwrap();
        let rows: BTreeSet<_> = state.page.rows.iter().map(|r| &r.name[..]).collect();
        // (one that no batch was acknowledged for has no row: "s2", idle for most of a run in these seeds)
        assert!(
            seed % 4 == 1 || ["s0", "s1", "s2"].iter().all(|r| rows.contains(r)),
            "seed {seed}: {rows:?}"
        );
        let has = s.at.iter().filter(|x| *x.1 <= stored);
        for (k, at) in has {
            assert!(
                rows.contains(&k.0[..]),
                "seed {seed}: {k:?} of entry {at}, and {rows:?}"
            );
        }
        let bucket: HashSet<_> = (all.into_iter()).map(|(b, _)| op::ident(&b)).collect();
        for (k, ident) in &s.acked {
            // (what a stream's own limits take, too)
            let taken = s.at.get(k).is_some_and(|&at| at <= stored);
            assert!(
                !taken || bucket.contains(ident),
                "seed {seed}: {k:?} of entry {} is nowhere",
                s.at[k]
            );
            there += taken as usize;
        }
    }
    assert!(runs > 150 && gone > 12 && late > 0, "{runs} {gone} {late}");
    assert!(there > 1000, "{there}");
}

/// Why: once retention took a tiered stream's batches from the disks, the archive's are the only ones,
/// and the table's index is what finds them (`CellTier`'s `Kept`). So every batch off the disks and not
/// past the archive's floor is in the pack that the index names, byte for byte, whoever led and however
/// late a pass landed; and a sweep takes what no index names of runs that are stored, never a pack that a
/// live chunk is in (`sweep_stored`).
#[test]
fn a_tiered_stream_s_batches_off_the_disks_are_where_its_index_says() {
    let (mut found, mut swept, mut restored, mut stored_past_it) = (0, 0, 0, 0);
    for seed in 0..12 {
        let mut s = Sim::new(seed);
        (s.retains, s.keeps, s.archive) = (Some(20 << 10), None, Some(400));
        // (the archive keeps them for good, or for a few seconds)
        s.tiered = Some(if seed % 2 == 0 { u64::MAX >> 1 } else { 3_000 });
        // (batches of some size, so a pass's of the stream fill more than a pack)
        s.bulk = if seed % 3 == 0 { 300 } else { 0 };
        for n in 0..N {
            s.stop(n);
            s.start(n);
        }
        let dir = tempfile::tempdir().unwrap();
        let url = format!("file://{}", dir.path().display());
        let cfg = serde_json::from_value(serde_json::json!({ "url": url })).unwrap();
        let put = bucket::archive(&cfg).unwrap();
        let get = bucket::packs_of(&cfg).unwrap();
        let mut on: [Option<(archive::Sealed, usize)>; N as usize] = Default::default();
        let (mut ever, mut stranger) = (BTreeSet::new(), None::<std::path::PathBuf>);
        // (a name that is no UTF-8 in the line's place a while: no listing reads, so no sweep, and the
        // passes store all the same)
        let mut odd = None;
        for i in 0..8_000 {
            s.step(i < 6_000);
            use std::os::unix::ffi::OsStrExt;
            match (i, &stranger, &odd) {
                (3_000, Some(at), None) => {
                    let at = at.with_file_name(std::ffi::OsStr::from_bytes(b"\xffodd"));
                    std::fs::write(&at, b"").unwrap();
                    odd = Some(at);
                }
                (4_000, _, Some(at)) => std::fs::remove_file(at).unwrap(),
                _ => {}
            }
            let n = s.rng.random_range(0..N);
            match on[n as usize].take() {
                None => {
                    let of = s.nodes[n as usize].core.as_mut().and_then(|c| c.to_store());
                    let most = if s.rng.random_bool(0.2) { 600 } else { 60 };
                    on[n as usize] = of.map(|r| (r, s.rng.random_range(0..most)));
                }
                Some((r, 0)) => {
                    let Ok(p) = put(&r) else { continue };
                    stored_past_it += (3_000..4_000).contains(&i) as usize;
                    // (each of its chunks counted, and said as of the newest batch in it: the archive keeps
                    // it by that)
                    assert!(
                        p.chunks >= p.index.len() as u64,
                        "{} {}",
                        p.chunks,
                        p.index.len()
                    );
                    for (stream, c) in &p.index {
                        let b = get(&c.pack, c.off, c.len).unwrap().expect("the pack");
                        let log = LogId {
                            stream: stream.to_string(),
                            writer: c.writer.to_string(),
                            epoch: c.epoch,
                        };
                        let chunk =
                            leader0_export::archive::decode_chunk(&b, &log, c.from, c.to).unwrap();
                        assert_eq!(Some(c.ms), chunk.accept_ms.iter().copied().max());
                    }
                    ever.extend(p.index.iter().map(|c| c.1.pack.to_string()));
                    // (an object of no run's in the line's place: no sweep takes it)
                    if let (None, Some(c)) = (&stranger, p.index.first()) {
                        let line = dir.path().join(c.1.pack.split_once('/').unwrap().0);
                        let at = line.join("notes");
                        std::fs::write(&at, b"an operator's").unwrap();
                        stranger = Some(at);
                    }
                    if let Some(c) = &mut s.nodes[n as usize].core {
                        c.indexed(r.first, p.last, &p.index);
                    }
                }
                Some((r, w)) => on[n as usize] = Some((r, w - 1)),
            }
            if i % 1000 != 999 {
                continue;
            }
            // (by the table that has applied the most)
            let of = s.nodes.iter().flat_map(|n| &n.core);
            let t = &of.max_by_key(|c| c.applied).unwrap().table;
            let packs = tiered_packs(dir.path());
            for c in t.index.values().flatten() {
                assert!(
                    packs.contains(&*c.pack),
                    "seed {seed}: {} is named and gone",
                    c.pack
                );
            }
            if i == 7_999 {
                swept += ever.difference(&packs).count();
            }
            let mut kept = vec![];
            for (k, ident) in &s.acked {
                let Some(&at) = s.at.get(k) else { continue };
                let floor = t.left.limits.last().map_or(0, |l| l.1.remote_of(&k.0));
                let live = s
                    .stamps
                    .get(k)
                    .is_some_and(|&ms| ms >= floor.saturating_add(2_000));
                if at >= t.left.oldest || at > t.left.stored || !live {
                    continue;
                }
                let has =
                    |c: &&Chunk| *c.writer == *k.1 && c.epoch == 1 && (c.from..c.to).contains(&k.2);
                let c = t.index.get(&*k.0).and_then(|of| of.iter().find(has));
                let c =
                    c.unwrap_or_else(|| panic!("seed {seed}: {k:?} of entry {at} is in no chunk"));
                // (by the ranged GET a cold read makes)
                let b = get(&c.pack, c.off, c.len).unwrap().expect("the pack");
                let log = LogId {
                    stream: k.0.clone(),
                    writer: k.1.clone(),
                    epoch: 1,
                };
                let chunk = leader0_export::archive::decode_chunk(&b, &log, c.from, c.to).unwrap();
                assert!(
                    chunk.batches.iter().any(|b| op::ident(b) == *ident),
                    "seed {seed}: {k:?}"
                );
                found += 1;
                if i == 7_999 {
                    kept.push(*ident);
                }
            }
            // (and a cell restored from the bucket has them: it reads every tiered pack)
            if i == 7_999 {
                let (_, got) = bucket::read(&cfg).unwrap();
                let got: BTreeSet<_> = got.iter().map(|b| op::ident(&b.0)).collect();
                for ident in &kept {
                    assert!(got.contains(ident), "seed {seed}: not restored");
                }
                restored += kept.len();
            }
        }
        // (a pack that is gone is none, not an error: a cold read skips it)
        let gone = ever.difference(&tiered_packs(dir.path())).next().cloned();
        assert!(gone.is_none_or(|p| get(&p, 0, 1).unwrap().is_none()));
        // (and a GET that fails otherwise is an error, not none: the read says so)
        let there = tiered_packs(dir.path()).into_iter().next().unwrap();
        assert!(get(&there, 1 << 40, 1).is_err());
        assert!(stranger.is_some_and(|at| at.exists()), "seed {seed}");
    }
    assert!(
        found > 500 && swept > 50 && restored > 50,
        "{found} {swept} {restored}"
    );
    assert!(
        stored_past_it > 5,
        "{stored_past_it} passes stored past a listing that fails"
    );
}

/// Why: the archive keeps a tiered class `remote_retention_ms`, as the leader's clock goes, whether or not
/// a segment is due to leave the disks; and it says so in a drop once an interval (`retention_interval_ms`),
/// not at every tick, or the log would be drops.
#[test]
fn a_tiered_class_s_floor_in_the_archive_rises_with_the_clock_an_interval_at_a_time() {
    let mut s = Sim::new(1);
    (s.retains, s.keeps, s.tiered) = (None, None, Some(1_000));
    for n in 0..N {
        s.stop(n);
        s.start(n);
    }
    let mut floors = vec![0];
    for _ in 0..6_000 {
        s.step(true);
        // (the newest that any node applied: each is as the log has it, some behind)
        let of = s.nodes.iter().flat_map(|n| &n.core);
        let f = of.map(|c| &c.table.left.limits).filter_map(|l| l.last());
        let f = f.map(|l| l.1.remote_of("x")).max().unwrap_or(0);
        if f > *floors.last().unwrap() {
            floors.push(f);
        }
    }
    assert!(floors.len() > 5, "{floors:?}");
    for w in floors.windows(2) {
        assert!(w[1] >= w[0] + AGED, "{floors:?}");
    }
    let last = *floors.last().unwrap();
    assert!(
        last <= s.now - 1_000 && last + 1_000 + 10 * AGED > s.now,
        "{last} {}",
        s.now
    );
}

/// Why: an op past the log's most is refused by every node, and the pass would be stored by none. One
/// whose index is past it is not proposed, and what it put is swept as a pass that never was; one of
/// fewer chunks is.
#[test]
fn a_run_whose_index_is_past_an_op_is_not_proposed() {
    let mut s = Sim::new(0);
    while !(s.whole() && (0..N).any(|n| s.core(n).leads())) {
        s.step(false);
    }
    let lead = (0..N).find(|&n| s.core(n).leads()).unwrap();
    let c = s.core(lead);
    let chunk = |n: u64| {
        let c = Chunk {
            writer: "w".into(),
            epoch: 1,
            from: n,
            to: n + 1,
            ms: 0,
            pack: "p".into(),
            off: 0,
            len: 1,
        };
        (Box::<str>::from("s"), c)
    };
    let many: Vec<_> = (0..(c.most() / 50) as u64).map(chunk).collect();
    c.indexed(1, 1, &many);
    assert!(c.storing.is_none());
    // (at its edge: an index that fills the op to its most is put, one a byte past it is not)
    let one = |pad: usize| {
        let (s, mut c) = chunk(0);
        c.pack = "p".repeat(pad).into();
        vec![(s, c)]
    };
    let base = serde_json::to_vec(&one(0)).unwrap().len();
    let fills = c.most() - 16 - base;
    c.indexed(1, 1, &one(fills + 1));
    assert!(c.storing.is_none());
    c.indexed(1, 1, &one(fills));
    assert!(c.storing.is_some());
}

/// The tiered streams' packs in a bucket of `file://dir`, by their names under it.
fn tiered_packs(dir: &Path) -> BTreeSet<String> {
    let mut all = BTreeSet::new();
    for line in std::fs::read_dir(dir).unwrap().flatten() {
        for o in std::fs::read_dir(line.path()).unwrap().flatten() {
            let name = format!(
                "{}/{}",
                line.file_name().to_string_lossy(),
                o.file_name().to_string_lossy()
            );
            if name
                .rsplit_once('.')
                .is_some_and(|(_, n)| n.starts_with('t'))
            {
                all.insert(name);
            }
        }
    }
    all
}

/// Why: a node that led goes on with what it was at, and the next leader stores the same and has it
/// dropped. What is gone from its disk is not to be a run that says it has it.
#[test]
fn a_run_whose_entries_went_meanwhile_is_not_stored() {
    let mut s = Sim::new(3);
    s.archive = Some(400);
    for n in 0..N {
        s.stop(n);
        s.start(n);
    }
    let (mut s, l) = aged_of(s);
    let dir = tempfile::tempdir().unwrap();
    let url = format!("file://{}", dir.path().display());
    let put = bucket::archive(&serde_json::from_value(serde_json::json!({ "url": url })).unwrap());
    let c = s.core(l);
    let run = c.to_store().unwrap();
    c.wal.drop_to(c.wal.store.last()).unwrap();
    let e = put.unwrap()(&run).unwrap_err().to_string();
    assert!(e.contains("went before they were stored"), "{e}");
}

/// Why: an edition's tenants and keys are to be the same on every node, whatever it started from: a
/// key that was taken back on one and opens a stream on another is a hole. So the state goes through
/// snapshots, restarts and the copy a lost disk is given, and each command is applied once.
#[test]
fn the_state_of_an_edition_is_the_same_on_every_node() {
    use crate::edition::model::{Names, of_the_tests};
    of_the_tests();
    let (mut starts, mut copies, mut noted) = (0, 0, 0);
    for seed in 0..12 {
        let mut s = Sim::new(seed);
        for i in 0..6_000u32 {
            s.step(true);
            if i % 40 == 0 {
                let (n, now) = (i / 40 % N, s.clock(i / 40 % N));
                if let Some(c) = &mut s.nodes[n as usize].core {
                    // (each name twice, from two nodes: one of them is told that it is taken)
                    let name = format!("n{}", i / 80);
                    c.submit(Kind::Command, vec![], name.into(), Req::Delete, now);
                    if i % 240 == 0 {
                        // (one that has the cell itself write a batch, to one of two streams)
                        let note = format!("note:log{}#{i}", i / 240 % 2);
                        c.submit(Kind::Command, vec![], note.into(), Req::Delete, now);
                    }
                }
            }
        }
        let t = together_then(s, |s| {
            let of = |n| {
                let c: &mut Core<Req> = s.core(n);
                c.table
                    .edition
                    .any()
                    .downcast_ref::<Names>()
                    .unwrap()
                    .0
                    .clone()
            };
            let all = [0, 1, 2].map(of);
            assert!(all[0] == all[1] && all[1] == all[2], "seed {seed}: {all:?}");
            let mut once: Vec<_> = all[0].iter().map(|n| &n.0).collect();
            once.sort_unstable();
            once.dedup();
            assert_eq!(once.len(), all[0].len(), "seed {seed}");
            assert!(once.len() > 20, "seed {seed}: {}", once.len());
            // (what the cell is to write itself is there, in turn and once, whoever led)
            let left = |s: &mut Sim| {
                (0..N).any(|n| {
                    let e = &s.core(n).table.edition;
                    let e = e.any().downcast_ref::<Names>().unwrap();
                    e.notes().any(|s| e.owed(s))
                })
            };
            for i in 0.. {
                if !left(s) {
                    break;
                }
                // (each waits for what is on its links, which is much by now)
                assert!(i < 60_000, "seed {seed}: what the cell writes is not there");
                s.step(false);
            }
            for n in 0..N {
                let t = &s.core(n).table;
                let e = t.edition.any().downcast_ref::<Names>().unwrap();
                let to = |s: &str| e.notes().filter(|x| *x == s).count() as u64;
                for s in ["log0", "log1"].into_iter().filter(|s| to(s) > 0) {
                    let l = &t.get(s).unwrap().logs[..];
                    assert_eq!((l.len(), l[0].next), (1, to(s)), "seed {seed}: node {n}");
                    noted += to(s);
                }
            }
            // (one that is applied again would undo what came after it: a class set, and set anew)
            let most = all[0].iter().map(|n| n.3).max();
            assert!(most <= Some(2), "seed {seed}: a command applied twice");
        });
        starts += t[5];
        copies += t[2];
    }
    assert!(starts > 12 && copies > 0, "{starts} {copies}");
    assert!(noted > 250, "{noted}");
}

/// Why: an operator changes a cap one node at a time, and starts each again. What a node makes of an entry is
/// then not to go by its own config: one would hold a writer's batch that is acknowledged, and another would
/// have refused it, as it applied it or as it read its log again. The leader's cap is the cell's.
#[test]
fn a_cap_on_writer_logs_is_the_same_on_nodes_whose_configs_differ() {
    let (mut starts, mut copies, mut refused) = (0, 0, 0);
    for seed in 0..12 {
        let mut s = Sim::new(seed);
        for i in 0..6_000u32 {
            // (each node's changes now and then, and it has it as it starts again)
            if i % 500 == 0 {
                s.caps[(i / 500 % N) as usize] = 2 + u64::from(i / 500 * 7 % 5);
            }
            s.step(true);
            let n = i / 10 % N;
            let now = s.clock(n);
            if i % 10 == 0
                && let Some(c) = &mut s.nodes[n as usize].core
            {
                let (stream, writer) = (format!("many{}", i / 600), format!("v{}", i / 20 % 12));
                let log = LogId {
                    stream,
                    writer,
                    epoch: 1,
                };
                let b = Batch::encode(&log, 0, &[(0, b"x")]).unwrap();
                c.submit(Kind::Append, vec![], b, Req::Delete, now);
            }
        }
        let t = together_then(s, |s| {
            let of = |n| {
                let t = &s.core(n).table;
                let logs = |i: u32| {
                    let s = t.get(&format!("many{i}"))?;
                    Some(
                        s.logs
                            .iter()
                            .map(|l| l.writer.to_string())
                            .collect::<Vec<_>>(),
                    )
                };
                (0..10).map(logs).collect::<Vec<_>>()
            };
            let all = [0, 1, 2].map(of);
            assert_eq!(all[0], all[1], "seed {seed}");
            assert_eq!(all[1], all[2], "seed {seed}");
            refused += all[0].iter().flatten().filter(|l| l.len() < 12).count();
        });
        starts += t[5];
        copies += t[2];
    }
    assert!(starts > 12 && copies > 0, "{starts} {copies}");
    assert!(refused > 60, "{refused}");
}

/// Why: a new cell's clients may be there before its leader's first look at retention, and what a stream has by then
/// it keeps: the leader says the cap before it takes anything.
#[test]
fn a_new_cell_has_its_cap_before_its_first_write() {
    let mut s = Sim::new(0);
    s.caps = [2; N as usize];
    for n in 0..N {
        s.stop(n);
        s.start(n);
    }
    // (more at each node than the cap, whichever leads)
    for w in 0..4 * N {
        let (n, now) = (w % N, s.clock(w % N));
        let (stream, writer) = ("many".to_string(), format!("v{w}"));
        let log = LogId {
            stream,
            writer,
            epoch: 1,
        };
        let b = Batch::encode(&log, 0, &[(0, b"x")]).unwrap();
        s.core(n)
            .submit(Kind::Append, vec![], b, Req::Delete, now + 10_000);
    }
    for _ in 0..500 {
        turn(&mut s);
    }
    for n in 0..N {
        let t = &s.core(n).table;
        assert_eq!(
            (t.most_logs(), t.get("many").unwrap().logs.len()),
            (2, 2),
            "node {n}"
        );
    }
}

/// Why: an entry that rotted, with batches that a stream keeps past the drop to come, may be in no
/// peer's log by the time the node asks for it: they let it go. It could then never seal again, and
/// a leader that does not drops nothing, for the whole cell. Their files have the batches.
#[test]
fn an_entry_that_rots_as_the_log_lets_go_of_it_holds_up_no_drop() {
    let (mut rotted, mut mended) = (0, 0);
    for seed in (1..640).step_by(8) {
        // (whether a file is looked at in time is by chance: 4 to 156 times in 48 runs of twenty seeds)
        if seed > 160 && mended > 0 {
            break;
        }
        let mut s = Sim::new(seed);
        let mut at: Option<(u64, u64)> = None;
        for i in 0..9_000 {
            turn(&mut s);
            if i % 3 == 0 {
                s.append(i % N);
            }
            let Some(n) = (0..N).find(|&n| s.core(n).leads()) else {
                continue;
            };
            if at.is_some() || s.dropped == 0 {
                mended += (at.is_some()
                    && s.nodes
                        .iter()
                        .any(|n| n.core.as_ref().unwrap().segs.mends(at.unwrap().0, "s2")))
                    as usize;
                continue;
            }
            let c = s.core(n);
            let Some(v) = View::of(&c.table, "s2", |l| (l.start, l.next)) else {
                continue;
            };
            let (recs, _) = v.records(&c.segs).unwrap();
            let sealed = c.table.left.oldest..=c.snapped;
            if let Some(r) = recs.last().filter(|r| sealed.contains(&r.idx)) {
                rot(&s, n, r.idx);
                at = Some((r.idx, s.dropped));
                rotted += 1;
            }
        }
        let Some((at, dropped)) = at else { continue };
        for n in 0..N {
            let c = s.core(n);
            assert!(
                c.unlinked > at.max(dropped),
                "seed {seed}: node {n} holds on to {at}"
            );
            s.seen(n);
        }
    }
    assert!(rotted > 5 && mended > 0, "{rotted} {mended}");
}

/// Why: a build of before wrote batches that this one does not read, and a log that has no
/// snapshot yet is replayed from its first entry: its positions would be dropped and its batches
/// served to clients that refuse them. Such a disk is refused by name, and left as it is.
#[test]
fn a_disk_of_an_earlier_build_is_refused_by_name() {
    let mut s = Sim::new(2);
    turn(&mut s);
    s.append(0);
    s.nodes[1].core = None;
    let cfg = s.cfg(1);
    let at = cfg.dir.join("cell.json");
    // (as that build wrote it: no format)
    let now = Disk::of(&std::fs::read(&at).unwrap()).unwrap();
    let line = format!(
        "{{\"nonce\":{},\"formed\":{:?},\"line\":{:?}}}",
        now.nonce, now.formed, now.line
    )
    .replace(", ", ",");
    let sum = xxhash_rust::xxh3::xxh3_64(line.as_bytes());
    let was = format!("{line}\n{sum:016x}\n");
    std::fs::write(&at, &was).unwrap();
    let e = Core::<Req>::open(cfg.clone(), 9).err();
    let e = e.map(|e| format!("{e:#}")).unwrap_or_default();
    assert!(e.contains("an earlier build"), "{e}");
    assert_eq!(std::fs::read(&at).unwrap(), was.as_bytes());
}

/// Why: a build of disk format 1 kept a vote in its record's payload alone, which this one does
/// not read: its votes would read as none, and the node vote twice in a term. Such a disk is
/// refused by name, and left as it is.
#[test]
fn a_disk_of_format_1_is_refused_by_name() {
    let mut s = Sim::new(2);
    turn(&mut s);
    s.append(0);
    s.nodes[1].core = None;
    let cfg = s.cfg(1);
    let at = cfg.dir.join("cell.json");
    let now = Disk::of(&std::fs::read(&at).unwrap()).unwrap();
    Disk { format: 1, ..now }.write(&cfg.dir).unwrap();
    let was = std::fs::read(&at).unwrap();
    let e = Core::<Req>::open(cfg.clone(), 9).err();
    let e = e.map(|e| format!("{e:#}")).unwrap_or_default();
    assert!(e.contains("format 1: this one reads only format 2"), "{e}");
    assert_eq!(std::fs::read(&at).unwrap(), was);
}

/// Why: a disk that lost its log, and not `cell.json` or its snapshots, began where the snapshot
/// ends as if it had all before it: it could vote twice in a term, and its readers met holes.
#[test]
fn a_node_of_a_cell_does_not_start_without_its_log() {
    let refused = |cfg: &Config| {
        let e = Core::<Req>::open(cfg.clone(), 9)
            .err()
            .map(|e| format!("{e:#}"));
        assert!(
            e.as_ref().is_some_and(|e| e.contains("lost its log")),
            "{e:?}"
        );
    };
    for empty in [false, true] {
        let lose = |cfg: &Config| {
            std::fs::remove_dir_all(&cfg.log.dir).unwrap();
            if empty {
                drop(leader0_storage::Log::open(cfg.log.clone()).unwrap());
            }
        };
        // with a snapshot
        let mut s = Sim::new(2);
        while s.core(1).snapped == 0 {
            turn(&mut s);
            s.append(0);
        }
        s.nodes[1].core = None;
        let cfg = s.cfg(1);
        drop(Core::<Req>::open(cfg.clone(), 9).unwrap());
        // (nor without a segment's index: its batches would read as if retention had them)
        let idx = seg::name(&cfg.dir, "idx", 1);
        let was = std::fs::read(&idx).unwrap();
        std::fs::remove_file(&idx).unwrap();
        let e = Core::<Req>::open(cfg.clone(), 9).err();
        assert!(e.is_some_and(|e| e.to_string().contains("no index")));
        std::fs::write(&idx, was).unwrap();
        // (nor as a new disk, on what `cell.json` was before its cell was formed)
        let (at, was) = (
            cfg.dir.join("cell.json"),
            Disk::of(&std::fs::read(cfg.dir.join("cell.json")).unwrap()).unwrap(),
        );
        Disk {
            nonce: was.nonce,
            ..Disk::default()
        }
        .write(&cfg.dir)
        .unwrap();
        let e = Core::<Req>::open(cfg.clone(), 9).err();
        assert!(e.is_some_and(|e| e.to_string().contains("corrupt")));
        // (nor under a new name, which takes the place of the one to be put back)
        std::fs::remove_file(&at).unwrap();
        let e = Core::<Req>::open(cfg.clone(), 9).err();
        assert!(e.is_some_and(|e| e.to_string().contains("no cell.json")));
        assert!(!at.exists());
        std::fs::write(&at, was.bytes()).unwrap();
        lose(&cfg);
        refused(&cfg);
        refused(&cfg);
        // and before the first entry: a node may stop right after its cell is formed, and goes on
        let mut cfg = Config {
            nodes: vec![0],
            ..s.cfg(0)
        };
        cfg.dir = s.dir.path().join("alone");
        cfg.log.dir = cfg.dir.join(LOG);
        std::fs::create_dir_all(&cfg.dir).unwrap();
        drop(Core::<Req>::open(cfg.clone(), 9).unwrap());
        drop(Core::<Req>::open(cfg.clone(), 9).unwrap());
        lose(&cfg);
        refused(&cfg);
    }
}

/// Why: a client waits for as long as the node says it does, and not less: a request let go of early
/// is one it sends again for nothing.
#[test]
fn a_request_waits_its_whole_time() {
    let mut s = Sim::new(3);
    let c = s.core(0);
    c.submit(Kind::Delete, vec![], Bytes::from("s"), Req::Delete, 100);
    c.submit(Kind::Append, vec![], Bytes::from("s"), Req::Delete, 100);
    assert!(c.expire(100, 100).is_empty());
    // (and what waits stays to be given to who leads next)
    assert!(c.leader().is_none() && c.waits().1 > 0);
    assert_eq!(c.expire(101, 101).len(), 2);
}

/// Why: a delete on its way to a leader may be carried out after its asker was told that nobody knows, and
/// take what was written since; and an owner who is told so of a claim or a batch loses its stream. The sooner
/// a node says so, the likelier: only what a client sends again anyway is let go of soon.
#[test]
fn only_a_batch_and_a_position_are_given_up_soon() {
    let mut s = Sim::new(3);
    let c = s.core(0);
    use Kind::*;
    for kind in [Delete, Command, Claim, Own, Move, Import, Append, Commit] {
        c.submit(kind, vec![], Bytes::from("s"), Req::Delete, 100);
    }
    assert_eq!(c.expire(100, 101).len(), 2);
    assert_eq!(c.expire(101, 101).len(), 6);
}

/// Why: a new leader counts what the one before it left in the log (rule `counts_tail`). Of an entry that does
/// not read it does not know whose it is, nor is it given those after it: were it to go on, it would let a
/// tenant have more than its share for all of its term.
#[test]
fn a_leader_that_cannot_count_its_log_takes_nothing() {
    let (mut s, l, _) = Sim::led(3);
    let c = s.core(l);
    c.cfg.shares = Arc::new(Shares::new([("s".into(), 1 << 20)].into(), 1 << 20, 1));
    c.count = std::mem::take(&mut c.count).read(c.cfg.shares.clone());
    // (three that reach nobody)
    for _ in 0..3 {
        s.append(l);
        s.round(l, false);
    }
    let last = s.core(l).last();
    assert!(s.core(l).applied + 3 <= last);
    for (at, takes) in [(0, true), (last - 1, false)] {
        if at > 0 {
            rot(&s, l, at);
        }
        s.core(l).tail = Tail::default();
        let had = s.core(l).last();
        s.append(l);
        s.round(l, false);
        assert_eq!(s.core(l).last() > had, takes, "{at}");
    }
}

/// Why: a second process on a running node's directory cleans up what it takes for a crash's
/// leftovers, such as a segment's index that no snapshot names yet, before it finds the log in use.
#[test]
fn a_second_process_touches_nothing_of_a_running_node() {
    let mut s = Sim::new(2);
    (0..200).for_each(|_| turn(&mut s));
    let cfg = s.cfg(0);
    let mine = [seg::name(&cfg.dir, "idx", 99), cfg.dir.join("copy")];
    std::fs::write(&mine[0], "").unwrap();
    std::fs::create_dir(&mine[1]).unwrap();
    let e = Core::<Req>::open(cfg.clone(), 9).err().unwrap();
    let locked = matches!(e.downcast_ref(), Some(leader0_storage::Error::Locked(_)));
    assert!(locked, "{e:#}");
    assert!(mine.iter().all(|p| p.exists()));
}

/// Why: an operator goes by what a refusal says. A damaged mark is no directory of an old release,
/// which would have them look for a cluster to copy from.
#[test]
fn a_refused_directory_is_named_for_what_it_is() {
    let s = Sim::new(2);
    let mut cfg = s.cfg(0);
    cfg.dir = s.dir.path().join("other");
    cfg.log.dir = cfg.dir.join(LOG);
    let (log, mv) = (cfg.dir.join("log"), cfg.dir.join("move"));
    std::fs::create_dir_all(&log).unwrap();
    let says = |cfg: &Config| format!("{:#}", Core::<Req>::open(cfg.clone(), 9).err().unwrap());
    std::fs::write(
        log.join("MANIFEST"),
        [&b"PCMF"[..], &7u32.to_le_bytes(), &[1; 90]].concat(),
    )
    .unwrap();
    assert!(says(&cfg).contains("0.10 or before"), "{}", says(&cfg));
    // (nothing copies into a cell yet: the operator is told to keep what runs, not to copy)
    assert!(
        says(&cfg).contains("keep the 0.10 cluster"),
        "{}",
        says(&cfg)
    );
    assert!(!says(&cfg).contains("Copy it"), "{}", says(&cfg));
    for damaged in [&b""[..], b"PCMF\xe8\x03\0\0 and so on"] {
        std::fs::write(log.join("MANIFEST"), damaged).unwrap();
        let e = says(&cfg);
        assert!(e.contains("corrupt") && !e.contains("0.10"), "{e}");
    }
    // a copy's switch that finds a log where its own goes
    std::fs::create_dir_all(mv.join(LOG)).unwrap();
    std::fs::create_dir_all(&cfg.log.dir).unwrap();
    std::fs::write(cfg.log.dir.join("x"), "").unwrap();
    let e = says(&cfg);
    assert!(e.contains("copy of a peer's files"), "{e}");
}

/// Why: a stream's old batches are in one file of the node's, once their entries went. One that
/// rots there is a copy lost like any other: a peer has it. An entry holds many streams' batches:
/// one had from a peer once hid the others', which read as if retention had taken them.
#[test]
fn a_kept_batch_that_does_not_read_is_had_from_a_peer() {
    let mut s = Sim::new(1);
    s.keeps = Some(("*", 1 << 40, None));
    for n in 0..N {
        let c = &mut s.core(n).cfg;
        c.keeps = [("*".to_string(), Some((1 << 40, None)))].into();
        // (by age: a cap has streams keep less once what they keep is half of it)
        (c.retention_bytes, c.retention_ms) = (None, Some(10_000));
    }
    let write = |s: &mut Sim, i: u32| {
        turn(s);
        if i.is_multiple_of(6) {
            // (more than one stream's in an entry)
            (0..4).for_each(|_| s.append(i / 6 % N));
        }
    };
    // `s2` and another stream have batches in an entry that is in no log any more
    let of = |c: &mut Core<Req>| {
        let o = c.segs.old()?;
        let recs = |s: &str| o.records(s).unwrap();
        let all = [recs("s0"), recs("s1")];
        recs("s2").into_iter().rev().find_map(|r| {
            let with = |(i, all): (usize, &Vec<(Rec, u64)>)| {
                let x = all.iter().find(|x| x.0.idx == r.0.idx)?;
                Some((r, ["s0", "s1"][i], x.0))
            };
            let gone = matches!(c.wal.store.entry(r.0.idx), Ok(None));
            gone.then(|| all.iter().enumerate().find_map(with))?
        })
    };
    let mut i = 0;
    let ((r, at), other, x) = loop {
        write(&mut s, i);
        i += 1;
        if i > 3_000
            && (0..N).all(|n| s.nodes[n as usize].seal.is_none() && of(s.core(n)).is_some())
        {
            break of(s.core(1)).unwrap();
        }
    };
    let old = s.core(1).segs.old().unwrap();
    let mut b = std::fs::read(&old.path).unwrap();
    b[at as usize + r.len as usize - 1] ^= 1;
    std::fs::write(&old.path, b).unwrap();
    let read = |s: &mut Sim, stream: &str, r: &Rec| {
        let c = s.core(1);
        let mut b = Batches::new(Place {
            stream,
            segs: &c.segs,
            store: &c.wal.store,
        });
        b.get(r)
    };
    let e = read(&mut s, "s2", &r).unwrap_err();
    let d = e.downcast_ref::<Damaged>().unwrap().clone();
    let mut out = std::mem::take(&mut s.nodes[1].out);
    assert!(!s.core(1).restore(&d, &mut out));
    s.nodes[1].out = out;
    s.round(1, false);
    s.flush(1);
    // (its answer waits behind what else is on its way)
    let there = (0..1_000).any(|_| {
        turn(&mut s);
        s.core(1).segs.mends(r.idx, "s2")
    });
    let both = |s: &mut Sim| {
        for (stream, r) in [("s2", &r), (other, &x)] {
            let b = read(s, stream, r).unwrap();
            assert_eq!(b.map(|b| op::ident(&b)), Some(r.ident), "{stream}");
        }
    };
    assert!(there);
    both(&mut s);
    // and a file to come has it whole again
    let whole = (0..30_000).any(|_| {
        write(&mut s, i);
        i += 1;
        !s.core(1).segs.mends(r.idx, "s2")
    });
    assert!(whole);
    s.seen(1);
    both(&mut s);
}

/// Why: a peer that lacks segments of the log says room that is spoken for already (rule
/// `counts_lag`), and a node with room of its own cannot see that the others have none, but by
/// what the leader says.
#[test]
fn a_leader_counts_what_a_peer_still_lacks_and_tells_the_others_that_it_is_closed() {
    const SEG: i64 = 16 << 10;
    let mut s = Sim::new(3);
    s.in_order = true;
    (0..500).for_each(|_| turn(&mut s));
    let l = (0..N).find(|&n| s.core(n).leads()).unwrap();
    let (slow, off) = ((l + 1) % N, (l + 2) % N);
    s.core(l).has(Some(1 << 40), u64::MAX, 0);
    let peer = |c: &mut Core<Req>, n: u32, spare| {
        c.peers.get_mut(&n).unwrap().spare = spare;
        c.has(Some(1 << 40), u64::MAX, 0);
        c.open
    };
    // (it has every entry: any room will do)
    peer(s.core(l), off, -1);
    assert!(!peer(s.core(l), slow, 0));
    assert!(peer(s.core(l), slow, 1));
    let said = |s: &mut Sim| s.core(l).say().closed;
    assert!(!said(&mut s));
    // the leader writes on, and neither hears it
    for _ in 0..400 {
        s.append(l);
        s.round(l, false);
        s.links.clear();
    }
    let r = &s.core(l).raft.as_ref().unwrap().raft;
    assert_eq!(r.state, raft::StateRole::Leader);
    let at = r
        .prs()
        .iter()
        .find(|p| node_of(*p.0) == slow)
        .unwrap()
        .1
        .matched;
    let lacks = s.core(l).wal.past(at) as i64;
    assert!(lacks > 1);
    assert!(!peer(s.core(l), slow, lacks * SEG));
    assert!(said(&mut s));
    // nor is a peer counted that takes no entry, whatever it has free
    s.core(l).peers.get_mut(&slow).unwrap().floor = true;
    assert!(!peer(s.core(l), slow, i64::MAX));
    s.core(l).peers.get_mut(&slow).unwrap().floor = false;
    // a follower with room takes none for a leader that is closed, and does once it is not
    let told = |s: &mut Sim, closed| {
        let mut p = s.core(l).say();
        p.closed = closed;
        let mut out = Out::default();
        s.core(slow).has(Some(1 << 40), u64::MAX, 0);
        s.core(slow).heard(l, Peer::Said(p), &mut out).unwrap();
        s.core(slow).takes()
    };
    let closed = said(&mut s);
    assert!(!told(&mut s, closed));
    assert!(peer(s.core(l), slow, lacks * SEG + 1));
    let closed = said(&mut s);
    assert!(told(&mut s, closed));
}

/// Why: a node that lets a client's write in with less room than the log's next segment, and then a drop's
/// writes, may have to stop for want of it. The runbook says eight segments: of a node as it ships.
#[test]
fn a_node_keeps_room_for_a_segment_and_a_drop() {
    let mut s = Sim::new(0);
    let c = s.core(0);
    let ships = leader0_storage::Config::new(c.cfg.dir.clone());
    assert_eq!(ships.spares, 1);
    c.cfg.log.segment_size = ships.segment_size;
    for (spares, segments) in [(0, 6), (1, 8)] {
        c.cfg.log.spares = spares;
        let files = c.segs.old_len() + c.snap + 2 * (64 << 10);
        assert_eq!(c.keep(0), segments * ships.segment_size + files, "{spares}");
    }
}

/// What node `n` has free, in steps of its own and hundredths of one, and it tells the others.
fn look(s: &mut Sim, n: u32, hundredths: u64) {
    let c = s.core(n);
    let free = c.a_step() * hundredths / 100;
    c.has(Some(free), u64::MAX, 0);
    let said = Peer::Said(c.say());
    (0..N).filter(|&m| m != n).for_each(|m| s.put(n, m, &said));
}

/// A cell that dropped nothing yet of what is past its age, and who leads it.
fn aged() -> (Sim, u32) {
    aged_of(Sim::new(3))
}
fn aged_of(mut s: Sim) -> (Sim, u32) {
    s.in_order = true;
    for n in 0..N {
        s.core(n).cfg.retention_bytes = None;
    }
    for i in 0..1500 {
        if i < 1200 {
            s.append(i % N);
        }
        turn(&mut s);
    }
    let l = (0..N).find(|&n| s.core(n).leads()).unwrap();
    assert!(s.core(l).wal.sealed().len() > 6);
    (s, l)
}

/// Why: what a node says of itself is all that the others know of its disk.
#[test]
fn a_node_says_what_its_disk_takes_from_its_start_on() {
    let (mut s, l) = aged();
    let snap = s.core(l).snap;
    assert!(snap > 0);
    s.stop(l);
    s.start(l);
    let c = s.core(l);
    assert_eq!(c.snap, snap);
    let step = c.a_step();
    c.has(Some(step), u64::MAX, 0);
    assert!(!c.say().floor);
    c.copying = true;
    assert!(c.say().floor);
    c.copying = false;
    c.has(Some(step - 1), u64::MAX, 0);
    assert!(c.say().floor);
    // and a copy is begun only if all of it fits
    let peer = (l + 1) % N;
    let said = s.core(peer).say();
    let dir = s.cfg(peer).dir;
    let real = leader0_export::disk::du(&dir);
    assert!(said.whole > real && said.whole < real * 3 / 2);
    let c = s.core(l);
    c.heard(peer, Peer::Said(said.clone()), &mut Out::default())
        .unwrap();
    c.has(Some(step + said.whole - 1), u64::MAX, 0);
    assert!(!c.may_copy(peer));
    c.has(Some(step + said.whole), u64::MAX, 0);
    assert!(c.may_copy(peer));
}

/// Why: a node of another release reads another thing in the same bytes. The two are to have no link, whichever
/// number is the greater, and the operator is to read which node it is, and both numbers.
#[test]
fn a_node_that_speaks_another_number_is_refused_by_name() {
    let mut s = Sim::new(3);
    let mut said = s.core(1).say();
    let c = s.core(0);
    let mut heard = |speaks| {
        c.peers.clear();
        said.speaks = speaks;
        let told = c.heard(1, Peer::Said(said.clone()), &mut Out::default());
        (told.map_err(|e| e.to_string()), c.peers.len())
    };
    assert_eq!(heard(SPEAKS), (Ok(()), 1));
    for other in [0, 14, 16, 17, 18, 20, SPEAKS - 1, SPEAKS + 1]
        .into_iter()
        .filter(|&o| o != SPEAKS)
    {
        let no = format!(
            "node 1 is of another release, and speaks {other} where this one speaks {SPEAKS}"
        );
        assert_eq!(heard(other), (Err(no), 0));
    }
}

/// Why: other files may take what a leader has to free the cell's disks with. It then drops
/// nothing, and leads on, though both others could (rule `yields`).
#[test]
fn a_leader_that_takes_no_entry_gives_the_lead_to_one_that_does() {
    let (mut s, l) = aged();
    for n in 0..N {
        s.core(n).cfg.retention_ms = Some(1_000);
    }
    let oldest = s.core(l).table.left.oldest;
    for _ in 0..300 {
        for n in 0..N {
            // (no node has room for clients' writes)
            look(&mut s, n, if n == l { 90 } else { 150 });
        }
        turn(&mut s);
    }
    assert!(!s.core(l).leads());
    // (it takes no entry itself till it has room)
    let dropped = |n| s.core(n).table.left.oldest > oldest;
    assert_eq!(
        (0..N)
            .filter(|&n| n != l)
            .map(dropped)
            .filter(|&d| d)
            .count(),
        2
    );
}

/// Why: a lead handed to who cannot take it stops the cell for as long as that is waited for, and
/// one handed between two short nodes goes back and forth.
#[test]
fn a_leader_gives_the_lead_to_a_member_with_the_whole_log_alone() {
    let (mut s, l) = aged();
    let [a, b] = [(l + 1) % N, (l + 2) % N];
    look(&mut s, l, 150);
    let c = s.core(l);
    let say = |c: &mut Core<Req>, n: u32, spare, floor| {
        let p = c.peers.get_mut(&n).unwrap();
        (p.spare, p.floor) = (spare, floor);
    };
    // (short itself, it puts no drop in the log)
    c.has(Some(0), u64::MAX, 0);
    c.cfg.retention_ms = Some(1);
    c.queue.clear();
    c.retain(1 << 40);
    assert!(c.queue.is_empty());
    let step = c.a_step();
    c.has(Some(step * 3 / 2), u64::MAX, 0);
    say(c, a, -1, false);
    say(c, b, 1, true);
    assert!(!c.yields(), "to none that is short, or that takes no entry");
    say(c, b, 1, false);
    let id = std::mem::take(&mut c.peers.get_mut(&b).unwrap().id);
    assert!(!c.yields(), "nor to a disk that is no member yet");
    c.peers.get_mut(&b).unwrap().id = id;
    let last = c.last();
    let raft = |c: &mut Core<Req>| {
        c.raft
            .as_mut()
            .unwrap()
            .raft
            .mut_prs()
            .get_mut(id)
            .unwrap()
            .matched = last - 65
    };
    raft(c);
    assert!(!c.yields(), "nor to one that is behind");
    c.raft
        .as_mut()
        .unwrap()
        .raft
        .mut_prs()
        .get_mut(id)
        .unwrap()
        .matched = last - 1;
    assert!(
        c.yields(),
        "something is always on its way, if clients write on"
    );
}

/// Why: a node that is to stop hands the lead over to a peer that can take it. One that copies
/// files, or takes no entry, cannot, however much room it has: the cell would take nothing till the
/// node gives up. One that is behind has the cell wait while it is sent the rest.
#[test]
fn a_node_that_stops_hands_the_lead_to_who_can_take_it() {
    for floor in [true, false] {
        let (mut s, l) = aged();
        let [a, b] = [(l + 1) % N, (l + 2) % N];
        let c = s.core(l);
        for (n, spare, floor) in [(a, 1 << 40, floor), (b, -1, false)] {
            let p = c.peers.get_mut(&n).unwrap();
            (p.spare, p.floor) = (spare, floor);
        }
        let [behind, id] = [a, b].map(|n| c.peers[&n].id);
        let r = c.raft.as_mut().unwrap();
        r.raft.mut_prs().get_mut(behind).unwrap().matched -= !floor as u64;
        assert!(c.hand_over());
        let to = c.raft.as_ref().unwrap().raft.lead_transferee;
        assert_eq!(to, Some(id));
    }
}

/// Why: what a leader's drop is let through for, room, is no reason to let a client's op through with it.
/// It would go before what the same client sent first: a delete then takes an append that came after it,
/// and that is acknowledged, or an append stays that the client had deleted.
#[test]
fn a_drop_is_proposed_alone_and_what_waits_keeps_its_order() {
    let log = LogId {
        stream: "d".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let b = Batch::encode(&log, 0, &[(0, b"x")]).unwrap();
    let gone = Bytes::from([&1u64.to_le_bytes()[..], b"d"].concat());
    let (append, delete) = ((Kind::Append, b), (Kind::Delete, gone));
    let kinds = |g: &[u8]| -> Vec<Kind> {
        let ops = op::ops(g, op::GROUP_HEAD).unwrap();
        ops.iter().map(|o| o.kind).collect()
    };
    for (own, sent) in [
        (Kind::Drop, [&append, &delete]),
        (Kind::Drop, [&delete, &append]),
        (Kind::Stored, [&append, &delete]),
        (Kind::Stored, [&delete, &append]),
    ] {
        let (mut s, l) = aged();
        let now = s.now;
        let c = s.core(l);
        let mut out = Out::default();
        while c.begin(now, &mut out).unwrap() {
            c.sync(&mut out).unwrap();
        }
        c.has(Some(1 << 40), u64::MAX, 0);
        let said = |c: &mut Core<Req>, floor| {
            let of = c.peers.values_mut();
            of.for_each(|p| (p.floor, p.spare) = (floor, 1 << 40));
        };
        // (no peer said yet what room it has)
        said(c, true);
        c.submit(sent[0].0, vec![], sent[0].1.clone(), Req::Delete, c.mono);
        c.enqueue();
        // (that group is full)
        c.queue.push(u64::MAX.to_le_bytes().to_vec());
        c.submit(sent[1].0, vec![], sent[1].1.clone(), Req::Delete, c.mono);
        c.enqueue();
        match own {
            Kind::Stored => c.stored(1, 1),
            _ => {
                c.cfg.retention_bytes = Some(1);
                c.dropping = None;
                c.retain(now);
            }
        }
        // (nor does what comes next join it)
        c.submit(sent[1].0, vec![], sent[1].1.clone(), Req::Delete, c.mono);
        c.enqueue();
        let went = |c: &mut Core<Req>| -> Vec<Kind> {
            let end = |c: &Core<Req>| c.raft.as_ref().unwrap().raft.raft_log.last_index();
            let was = end(c);
            c.give(now, &mut Out::default());
            let log = &c.raft.as_ref().unwrap().raft.raft_log;
            let of = log.entries(was + 1, None, raft::GetEntriesContext::empty(false));
            of.unwrap().iter().flat_map(|e| kinds(&e.data)).collect()
        };
        assert_eq!(went(c), [own]);
        said(c, false);
        c.has(Some(1 << 40), u64::MAX, 0);
        assert_eq!(went(c), [sent[0].0, sent[1].0, sent[1].0]);
    }
}

/// Why: held back all together, groups that are more than the disk takes at once never go, and the
/// thread looks at them without a pause.
#[test]
fn a_leader_short_of_room_takes_groups_one_by_one_and_lets_go_of_what_never_fits() {
    let (mut s, l) = aged();
    let now = s.now;
    let c = s.core(l);
    let mut out = Out::default();
    // (drops: of what else comes, none is in the last half roll)
    let put = |c: &mut Core<Req>, n: usize| {
        for _ in 0..n {
            let b = vec![1u8; 700 << 10];
            c.alone(Kind::Drop, &[&b]);
        }
    };
    let (step, one) = (c.a_step(), 2 * ((700 << 10) + 1000));
    put(c, 3);
    assert_eq!(c.queue.len(), 3);
    for left in [2, 1, 0] {
        c.has(Some(step + one + one / 2), u64::MAX, 0);
        // (one is more than a round here: the next finds that there is no room)
        c.give(now, &mut out);
        c.give(now, &mut out);
        assert_eq!(c.queue.len(), left);
        assert_eq!(c.held, left > 0);
    }
    // (none fits, however long it waits)
    put(c, 3);
    c.has(Some(step + one / 2), u64::MAX, 0);
    c.give(now, &mut out);
    assert!(c.queue.is_empty() && !c.floor());
    // (what fits behind it goes)
    put(c, 1);
    let small = vec![1u8; 400 << 10];
    c.alone(Kind::Drop, &[&small]);
    assert_eq!(c.queue.len(), 2);
    c.has(Some(step + one - 1_900), u64::MAX, 0);
    c.give(now, &mut out);
    assert!(c.queue.is_empty() && c.left < c.told);
    // and what waits for the next look at the disk is no work
    let (mut s, l) = aged();
    let now = s.now;
    let c = s.core(l);
    while c.begin(now, &mut out).unwrap() {
        c.sync(&mut out).unwrap();
    }
    put(c, 1);
    c.has(Some(step + one / 2), u64::MAX, 0);
    c.told += 1;
    assert!(c.due());
    c.give(now, &mut out);
    assert!(!c.queue.is_empty() && !c.due());
}

/// Why: a peer that takes no entry would have the leader read and send megabytes at each tick, for
/// as long as its disk is short.
#[test]
fn a_peer_that_takes_no_entry_is_sent_none() {
    let (mut s, l) = aged();
    let short = (l + 1) % N;
    let mut sent = 0;
    s.counted = Some((l, short));
    for i in 0..600 {
        for n in 0..N {
            look(&mut s, n, if n == short && i >= 50 { 50 } else { 1_000 });
        }
        if i < 300 {
            s.append(l);
        }
        turn(&mut s);
        if i == 53 {
            (sent, s.entries) = (s.entries, 0);
        }
    }
    assert!(sent > 0);
    assert_eq!(s.entries, 0);
    let ends = |s: &mut Sim| [0, 1, 2].map(|n| s.core(n).applied);
    let e = ends(&mut s);
    assert!(e[short as usize] < e[l as usize]);
    // it has room again
    for _ in 0..400 {
        (0..N).for_each(|n| look(&mut s, n, 1_000));
        turn(&mut s);
    }
    let e = ends(&mut s);
    assert_eq!(e[short as usize], e[l as usize]);
}

/// Why: what streams keep of all that a drop takes is written before any of it goes. A drop of a
/// quarter of the log, committed, would then end each node whose disk has less, at each start.
#[test]
fn a_drop_takes_no_more_than_the_disks_have_room_to_keep_of_it() {
    const SEG: u64 = 16 << 10;
    let (mut s, l) = aged();
    let now = s.now;
    let c = s.core(l);
    c.cfg.keeps = [("*".to_string(), Some((1u64 << 40, None)))].into();
    c.cfg.retention_ms = Some(1);
    let peers: Vec<u32> = c.peers.keys().copied().collect();
    let takes = |c: &mut Core<Req>, spare: i64| {
        for n in &peers {
            c.peers.get_mut(n).unwrap().spare = spare;
        }
        c.has(Some(1 << 40), u64::MAX, 0);
        c.dropping = None;
        c.queue.clear();
        c.retain(now + 100_000);
        let b = &c.queue[0][op::GROUP_HEAD + op::OP_HEAD..];
        let (to, _): (u64, Limits) = serde_json::from_slice(b).unwrap();
        c.wal.sealed().len() - c.wal.past(to)
    };
    assert_eq!(takes(c, -5), 1);
    assert_eq!(takes(c, 0), 1);
    assert_eq!(takes(c, 3 * SEG as i64), 4);
    let all = takes(c, 1 << 40);
    assert!(all > 5, "{all}");
    // (with no class too: what waited at a gap goes to that file, if what showed it stays)
    c.cfg.keeps.clear();
    c.table.left.limits.clear();
    assert_eq!(takes(c, 3 * SEG as i64), 4);
    assert!(c.a_step() >= 3 * SEG + c.snap);
}

/// Why: the files of a segment that find no room are made in vain, again and again; and the index and
/// the snapshot each may take as much as a segment.
#[test]
fn a_segment_ends_only_where_there_is_room_for_its_files() {
    let (mut s, l) = aged();
    let now = s.now;
    // (one that is being made is done first)
    s.seal(l);
    let c = s.core(l);
    c.cfg.segment.0 = 0;
    let need = 2 * c.cfg.log.segment_size + c.snap;
    for (left, ends) in [(need - 1, false), (need, true)] {
        c.left = left;
        let mut out = Out::default();
        c.begin(now, &mut out).unwrap();
        assert_eq!(out.seal.is_some(), ends);
    }
}

/// Why: a node may take the drops of a leader that did not know its disk. What streams keep of
/// them is often little, and frees the disk: held back for the worst that it might be, it kept
/// the disk full of what nobody wants, for good.
#[test]
fn a_short_disk_is_freed_when_streams_keep_little_of_a_drop() {
    const SEG: u64 = 16 << 10;
    let (mut s, l) = aged();
    let small = (l + 1) % N;
    for n in 0..N {
        let c = &mut s.core(n).cfg;
        c.keeps = [("*".to_string(), Some((1 << 10, None)))].into();
        c.retention_ms = Some(1);
    }
    let dir = s.cfg(small).dir;
    let used = || leader0_export::disk::du(&dir);
    let was = used();
    // (a step, and the segment and its index that the log may begin before the drop comes: when it
    // does goes by the log's own thread. With less it takes no entry, the drop either)
    s.size[small as usize] = was + 9 * SEG;
    for i in 0..1_500 {
        let free = s.size[small as usize].saturating_sub(used());
        s.core(small).has(Some(free), u64::MAX, 0);
        for n in (0..N).filter(|&n| n != small) {
            // (the leader does not know)
            if let Some(p) = s.core(n).peers.get_mut(&small) {
                p.spare = i64::MAX;
            }
        }
        if i % 10 == 0 {
            s.append(l);
        }
        turn(&mut s);
    }
    assert!(used() < was * 3 / 5, "{} of {was}", used());
}

/// Why: two nodes may be offered a copy at once. What ends one offer is to leave the other's time to
/// run: with that gone, a copy that fails while its connection stays is waited for without end.
#[test]
fn an_offer_that_ends_leaves_the_others() {
    let (mut s, _) = aged();
    let lead = (0..N).find(|&n| s.core(n).leads()).unwrap();
    let c = s.core(lead);
    let me = c.me;
    let of = c.members().voters.into_iter().filter(|&id| id != me);
    let of: Vec<u64> = of.collect();
    let snap = |c: &Core<_>| {
        let prs = c.raft.as_ref().unwrap().raft.prs();
        [0, 1].map(|i| prs.get(of[i]).unwrap().state == raft::ProgressState::Snapshot)
    };
    for &id in &of {
        let r = c.raft.as_mut().unwrap();
        r.raft.mut_prs().get_mut(id).unwrap().become_snapshot(1);
        c.snapshots.push((id, 40));
    }
    assert_eq!(snap(c), [true, true]);
    c.lost(node_of(of[0]));
    assert_eq!(snap(c), [false, true]);
    assert_eq!(c.snapshots, [(of[1], 40)]);
}

/// Why: the log ends its node when its list is full, again at each start. The majority's stop comes
/// long before, but not for a node that lists more segments than the others: it alone has none left,
/// and is to take no entry though the leader sends it some (rule `listed`).
#[test]
fn a_node_at_the_end_of_its_logs_list_takes_no_entry() {
    let (mut s, _) = aged();
    let lead = (0..N).find(|&n| s.core(n).leads()).unwrap();
    let late = (lead + 1) % N;
    for (list, takes) in [(LIST / 3, false), (LIST / 3 + 1, true)] {
        let (had, led) = (s.core(late).last(), s.core(lead).last());
        for _ in 0..300 {
            for n in 0..N {
                let list = if n == late { list } else { u64::MAX };
                let c = s.core(n);
                c.has(None, list, 0);
                assert_eq!(c.floor(), !takes && n == late, "node {n}, {list}");
                let p = Peer::Said(c.say());
                (0..N).filter(|&m| m != n).for_each(|m| s.put(n, m, &p));
            }
            s.append(lead);
            turn(&mut s);
        }
        assert!(s.core(lead).last() > led + 10, "{list}");
        assert_eq!(s.core(late).last() > had, takes, "{list}");
    }
}

/// Why: with an archive a drop takes only what is said to be stored, and that is an entry too. One that
/// waited, with the writes, for room that only the drop gives would keep the cell shut for good,
/// after a bucket that was away for long (rule `stores_shut` of `CellRoom`): room on the disk, or in the
/// list of the log's segments.
#[test]
fn a_short_cell_says_what_is_stored_and_frees_its_disks() {
    for full in ["disk", "list"] {
        let (mut s, _) = aged();
        for n in 0..N {
            let c = &mut s.core(n).cfg;
            (c.archive, c.retention_ms) = (Some(400), Some(1));
        }
        for _ in 0..2_000 {
            for n in 0..N {
                let c = s.core(n);
                // (the last half roll is taken too: what other files took, or deletes. Of a list, all
                // that is left before it takes no entry)
                let short = c.keep(0) - c.small() - 1;
                match full {
                    "disk" => c.has(Some(short), u64::MAX, 0),
                    _ => c.has(None, LIST / 3 + 1, 0),
                }
                assert!(!c.takes(), "{full}");
                if let Some(r) = c.to_store() {
                    let upto = r.table().unwrap().0.upto;
                    c.stored(r.first, upto);
                }
                let p = Peer::Said(c.say());
                (0..N).filter(|&m| m != n).for_each(|m| s.put(n, m, &p));
            }
            turn(&mut s);
        }
        let left = [0, 1, 2].map(|n| (s.core(n).table.left.stored, s.core(n).table.left.oldest));
        assert!(
            left.iter().all(|l| l.0 > 100 && l.1 > 100),
            "{full}: {left:?}"
        );
    }
}

/// Why: an operator gives a class of streams a limit, or takes it away, while the bucket is behind. What
/// the bucket has yet to have is all still shown and given to it, or it is on no disk and in no bucket
/// one day. And a cell that nobody writes to comes to rest: its log would fill with drops.
#[test]
fn limits_that_come_and_go_take_nothing_that_the_archive_has_not() {
    let mut s = Sim::new(3);
    (0..N).for_each(|n| s.core(n).cfg.keeps.clear());
    let (mut s, l) = aged_of(s);
    let shown = |s: &mut Sim| {
        let c = s.core(l);
        let views = (0..3).filter_map(|i| View::past(&c.table, &format!("s{i}"), 0));
        let n = views.map(|v| v.rest(&c.segs).unwrap().0.len());
        n.sum::<usize>()
    };
    (0..300).for_each(|_| turn(&mut s));
    let all = shown(&mut s);
    assert!(all > 500, "{all}");
    let class = |ms| [("*".to_string(), Some((200u64, ms)))].into();
    for keeps in [
        BTreeMap::new(),
        class(None),
        BTreeMap::new(),
        class(Some(1)),
    ] {
        for n in 0..N {
            let c = &mut s.core(n).cfg;
            (c.archive, c.keeps) = (Some(400), keeps.clone());
            // (or a limit by age is said anew each time that it takes more)
            c.retention_interval_ms = 1 << 40;
        }
        (0..300).for_each(|_| turn(&mut s));
        assert_eq!(shown(&mut s), all, "{keeps:?}");
        let was = s.core(l).last();
        (0..300).for_each(|_| turn(&mut s));
        assert_eq!(s.core(l).last(), was, "{keeps:?}");
    }
    // the archive has some of it, and the limits take that
    s.core(l).stored(1, 300);
    (0..300).for_each(|_| turn(&mut s));
    let left = shown(&mut s);
    assert!(left < all && left > 100, "{left} of {all}");
}

/// Why: a cell that had limits before it had an archive, whose bucket is away: what the table says that
/// they took is what the next drop says, or the leader logs one each time it looks, for ever.
#[test]
fn a_cell_that_nobody_writes_to_rests_once_it_has_an_archive() {
    let (mut s, l) = aged();
    (0..300).for_each(|_| turn(&mut s));
    assert!(!s.core(l).table.left.limits.is_empty());
    for n in 0..N {
        let c = &mut s.core(n).cfg;
        (c.archive, c.retention_interval_ms) = (Some(400), 1 << 40);
    }
    (0..300).for_each(|_| turn(&mut s));
    let c = s.core(l);
    let taken = c.table.left.limits.last().unwrap().1.taken;
    assert!(taken.is_some_and(|t| t > 0), "{taken:?}");
    let was = c.last();
    (0..300).for_each(|_| turn(&mut s));
    assert_eq!(s.core(l).last(), was);
    // (over its cap too, with the bucket away again: it drops what is stored, once)
    (0..N).for_each(|n| s.core(n).cfg.retention_bytes = Some(1));
    s.core(l).stored(1, 300);
    (0..300).for_each(|_| turn(&mut s));
    assert_eq!(s.core(l).table.left.oldest, 301);
    let was = s.core(l).last();
    (0..300).for_each(|_| turn(&mut s));
    assert_eq!(s.core(l).last(), was);
}

/// Why: retire waits till the archive has `written`. The log's own entries are not sealed by age:
/// one counted would have an idle cell's archive never get there. And every node is to say the
/// same, whichever is asked.
#[test]
fn the_logs_own_entries_are_nothing_that_was_written() {
    let (mut s, l) = aged();
    (0..N).for_each(|n| s.core(n).cfg.archive = Some(400));
    (0..300).for_each(|_| turn(&mut s));
    let was = s.core(l).table.left.written;
    let last = s.core(l).last();
    assert!(was > 0);
    s.core(l).stored(1, 300);
    (0..300).for_each(|_| turn(&mut s));
    assert!(s.core(l).last() > last);
    (0..N).for_each(|n| assert_eq!(s.core(n).table.left.written, was, "node {n}"));
    // a segment is sealed by age with an entry of the log's own after a client's, and each node
    // starts from a snapshot that goes past it
    s.append(l);
    for _ in 0..50 {
        turn(&mut s);
    }
    let was = s.core(l).table.left.written;
    s.core(l).stored(1, 301);
    (0..600).for_each(|_| turn(&mut s));
    for n in 0..N {
        assert!(s.core(n).snapped > was, "node {n}: {}", s.core(n).snapped);
        s.stop(n);
        s.start(n);
        assert_eq!(s.core(n).table.left.written, was, "node {n}");
    }
}

/// Why: what the archive has is an entry, applied a while after it is said. Given it all again meanwhile
/// the archive would store each segment twice; never again, once that entry was lost with its
/// leader, the archive would stand still for good.
#[test]
fn the_archive_is_given_the_same_again_only_once_its_word_is_lost() {
    let (mut s, l) = aged();
    let c = s.core(l);
    c.cfg.archive = Some(400);
    assert_eq!(c.to_store().map(|s| s.first), Some(1));
    c.stored(1, c.snapped - 1);
    let (said, at) = c.storing.unwrap();
    // (up to and with the entry before its own; and for 500 ticks)
    for (applied, ticks, given) in [
        (said, at, false),
        (said - 1, at + 499, false),
        (said + 1, at, true),
        (said, at + 500, true),
        (said, at + 900, true),
    ] {
        (c.applied, c.ticks) = (applied, ticks);
        assert_eq!(
            c.to_store().is_some(),
            given,
            "{applied} of {said}, {ticks} of {at}"
        );
    }
}

/// Why: a command that died before it was done has said nothing of what is lost. Its disk, a blank one
/// too, must not serve as a cell then: it is one of three that has no majority.
#[test]
fn a_blank_disk_is_no_cell_of_one_before_the_last_write_of_form() {
    let s = Sim::new(5);
    let cfg = Config {
        dir: s.dir.path().join("blank"),
        ..s.cfg(0)
    };
    std::fs::create_dir_all(&cfg.dir).unwrap();
    let cfg = Config {
        log: leader0_storage::Config::new(cfg.dir.join(LOG)),
        ..cfg
    };
    form_alone(&cfg, 7, 9).unwrap();
    let mut c = Core::<Req>::open(cfg, 8).unwrap();
    // (what the disk was formed as is its first write)
    assert_eq!(c.say().formed.len(), 3);
    // (a term of its own, which no leader of before had, and its entries are of it)
    assert_eq!(
        (c.hard().term, c.wal.store.term_of(c.last()).unwrap()),
        (1, 1)
    );
    while c.applied < c.last() {
        let mut out = Out::default();
        c.begin(0, &mut out).unwrap();
        c.sync(&mut out).unwrap();
    }
    assert_eq!((c.members().voters, c.table.left.again), (vec![c.me], 9));
}

/// Why: what does not fit waits for room, and all goes on as it was: written to the disk's end, it
/// would end the node, again at each start.
#[test]
fn a_segment_whose_files_find_no_room_is_tried_again() {
    let (mut s, l) = aged();
    while s.nodes[l as usize].seal.is_none() {
        s.append(l);
        turn(&mut s);
    }
    let (h, _) = s.nodes[l as usize].seal.take().unwrap();
    let c = s.core(l);
    let full = std::io::Error::from(ErrorKind::StorageFull);
    c.sealed(h.clone(), Err(full.into())).unwrap();
    c.has(Some(1 << 40), u64::MAX, 0);
    let again = |c: &mut Core<Req>, ticks| {
        for _ in 0..ticks {
            c.tick(s.now);
        }
        let mut out = Out::default();
        while c.begin(s.now, &mut out).unwrap() {
            c.sync(&mut out).unwrap();
        }
        out.seal
    };
    let c = s.nodes[l as usize].core.as_mut().unwrap();
    assert!(again(c, CROWDED - 1).is_none());
    c.has(Some(0), u64::MAX, 0);
    assert!(again(c, 1).is_none(), "nor while there is no room at all");
    c.has(Some(1 << 40), u64::MAX, 0);
    assert_eq!(again(c, 0), Some(h));
    // (any other failure is the storage's)
    let h = SnapHead::default();
    let other = std::io::Error::from(ErrorKind::PermissionDenied);
    assert!(c.sealed(h, Err(other.into())).is_err());
}

/// Why: what streams keep is written again at each drop, beside what there is of it. A step
/// has room for that: a cell that shut for as long as it takes would shut at each drop.
#[test]
fn the_files_being_made_are_no_room_that_is_gone() {
    let (mut s, l) = aged();
    let c = s.core(l);
    let step = c.a_step();
    c.table.fill.seg += 1;
    let tmp = seg::name(&c.cfg.dir, "snap", c.table.fill.seg - 1).with_extension("tmp");
    let half = c.snap / 2;
    std::fs::write(&tmp, vec![0; half as usize]).unwrap();
    c.sealing = true;
    c.has(Some(step - half), u64::MAX, 0);
    assert!(!c.floor());
    c.has(Some(step - half - 1), u64::MAX, 0);
    assert!(c.floor());
    // (nothing is being made)
    c.sealing = false;
    c.has(Some(step - half), u64::MAX, 0);
    assert!(c.floor());
    // more than there was is not in the step
    std::fs::write(&tmp, vec![0; 3 * c.snap as usize]).unwrap();
    c.sealing = true;
    c.has(Some(step - c.snap - 1), u64::MAX, 0);
    assert!(c.floor());
}

/// Why: what frees a disk is an entry too, and it takes room on a majority before it gives any. The
/// disks are of any size, other files come and go on them, and age frees them now and then: none
/// is ever written to past its end, and the cell takes writes again each time there is room.
#[test]
fn a_cell_never_fills_its_disks_and_takes_writes_again_after_a_drop() {
    const SEG: u64 = 16 << 10;
    for seed in 0..6 {
        let mut s = Sim::new(seed * 2);
        s.in_order = true;
        s.reader = None; // (whose writers, each new, are most of a snapshot)
        for n in 0..N {
            let c = &mut s.core(n).cfg;
            (c.retention_bytes, c.retention_ms) = (None, Some(12_000));
            if seed % 2 == 1 {
                c.keeps = [("s1".to_string(), Some((40u64 << 10, None)))].into();
            }
        }
        let size: Vec<u64> = (0..N).map(|_| s.rng.random_range(42..54) * SEG).collect();
        let tell = |s: &mut Sim, n: u32, free, always: bool| {
            let c = s.core(n);
            let before = c.say();
            c.has(free, u64::MAX, 2 * SEG);
            let said = c.say();
            if always || c.news(&before) != c.news(&said) {
                let p = Peer::Said(said);
                (0..N).filter(|&m| m != n).for_each(|m| s.put(n, m, &p));
            }
        };
        let mut others = [0; N as usize];
        let (mut was, mut shut, mut opened) = (true, 0, 0);
        for i in 0..12_000 {
            let n = i % N;
            if s.rng.random_bool(0.002) {
                // (they too find no room on a full disk)
                let used = leader0_export::disk::du(&s.cfg(n).dir);
                let more = s.rng.random_bool(0.5) && used + SEG <= size[n as usize];
                others[n as usize] = more as u64 * SEG;
            }
            for n in 0..N {
                let used = leader0_export::disk::du(&s.cfg(n).dir);
                let size = size[n as usize] - others[n as usize];
                s.size[n as usize] = size;
                assert!(used <= size, "seed {seed}, turn {i}: {used} of {size}");
                tell(&mut s, n, Some(size - used), i % 50 == n);
            }
            if s.core(n).takes() {
                (0..4).for_each(|_| s.append(n));
            }
            // (what is no append comes also while appends are refused, more than there is room for)
            if !was && i % 4_000 < 1_000 {
                let now = s.clock(n);
                for _ in 0..8 {
                    let by = s.rng.random::<u64>().to_le_bytes().to_vec();
                    let gone = Bytes::from(vec![b'g'; 100]);
                    s.core(n).submit(Kind::Delete, by, gone, Req::Delete, now);
                }
            }
            // (the one with the smallest disk may be left behind, and the others go on)
            let takes = (0..N).any(|n| s.core(n).takes());
            if takes != was {
                (was, opened) = (takes, opened + takes as usize);
                shut += !takes as usize;
            }
            turn(&mut s);
        }
        let snap = s.core(0).snap;
        assert!(snap < 8 << 10, "seed {seed}: a snapshot of {snap}");
        assert!(opened > 1, "seed {seed}: shut {shut} times, open {opened}");
        // one left behind copies its peers' files, once there is room for them beside its own
        s.size = [u64::MAX; N as usize];
        let ends = |s: &mut Sim| [0, 1, 2].map(|n| s.core(n).applied);
        for i in 0..3_000 {
            if i % 50 == 0 {
                (0..N).for_each(|n| tell(&mut s, n, None, true));
            }
            turn(&mut s);
        }
        let e = ends(&mut s);
        assert!(e.iter().all(|&n| n == e[0]), "seed {seed}: {e:?}");
    }
}

/// Why: a log lists so many segments and no more (some 1,300), whatever its disk has: at one more it
/// takes nothing, and its node ends, again at each start. So it is room like the disks', and what
/// frees it is an entry too (rule `listed`; `model_sim` found a cell that went on past the end of
/// one node's list, seed 991).
#[test]
fn a_cell_never_fills_its_logs_lists_and_takes_writes_again_after_a_drop() {
    for seed in 0..6 {
        let mut s = Sim::new(seed * 2 + 1);
        s.in_order = true;
        for n in 0..N {
            let c = &mut s.core(n).cfg;
            (c.retention_bytes, c.retention_ms) = (None, Some(12_000));
        }
        // (nodes differ in how many they list of the same entries)
        let most: Vec<u64> = (0..N).map(|_| s.rng.random_range(50..80)).collect();
        let (mut was, mut opened) = (true, 0);
        for i in 0..9_000 {
            let n = i % N;
            for n in 0..N {
                let has = s.core(n).wal.sealed().len() as u64 + 1;
                let most = most[n as usize];
                assert!(has <= most, "seed {seed}, turn {i}: {has} of {most}");
                let c = s.core(n);
                let before = c.say();
                c.has(None, most - has, 0);
                let said = c.say();
                if i % 50 == n || c.news(&before) != c.news(&said) {
                    let p = Peer::Said(said);
                    (0..N).filter(|&m| m != n).for_each(|m| s.put(n, m, &p));
                }
            }
            if s.core(n).takes() {
                (0..4).for_each(|_| s.append(n));
            }
            let takes = (0..N).any(|n| s.core(n).takes());
            opened += (takes && !was) as usize;
            was = takes;
            turn(&mut s);
        }
        assert!(opened > 1, "seed {seed}: open {opened}");
    }
}

/// Why: with retention by age a segment may go at each turn, and each drop has the file of what is
/// kept written again, however large: a few times in the age, not once a segment. The price is data
/// that stays past its age, and an operator is told how long: a quarter, and what a segment takes
/// to fill and to go.
#[test]
fn retention_by_age_writes_what_is_kept_a_few_times_in_the_age() {
    let mut s = Sim::new(1);
    let age = 30_000; // (some 20 segments)
    for n in 0..N {
        let c = &mut s.core(n).cfg;
        (c.retention_bytes, c.retention_ms) = (None, Some(age));
        c.keeps = [("*".to_string(), Some((1 << 40, None)))].into();
    }
    s.keeps = Some(("*", 1 << 40, None));
    let (mut was, mut files, from) = (0, 0, s.now);
    for i in 0..30_000 {
        turn(&mut s);
        // (few enough that no writer comes to `HELD_MAX`: one that skipped a number never sends it)
        if i % 10 == 0 {
            s.append(0);
        }
        if let Some(o) = s.core(0).segs.old().filter(|o| o.n != was) {
            (was, files) = (o.n, files + 1);
        }
        // (a drop is one entry: it is taken as soon as the cell takes any)
        let past = s.now.saturating_sub(age * 5 / 4 + age / 50);
        let leader = (0..N).find(|&n| s.core(n).leads());
        let left = leader.and_then(|n| s.core(n).wal.retire(None, Some(past)));
        assert_eq!(
            left, None,
            "turn {i}: it holds on to what is long past its age"
        );
    }
    let ages = (s.now - from) / age;
    assert!(
        files > 2 && files < 5 * ages,
        "{files} files in {ages} ages"
    );
    // (an operator's "never": no sum of it comes round to an age of no time, by which all would go)
    let (now, c) = (s.now, s.core(0));
    c.cfg.retention_ms = Some(u64::MAX);
    assert_eq!(c.over(now), None);
}

/// Why: the quarter that retention by age waits is for the file of what is kept. With nothing kept
/// there is none to write, and an operator's age is the age, but for what a segment takes to fill.
#[test]
fn retention_by_age_does_not_wait_where_nothing_is_kept() {
    let mut s = Sim::new(1);
    // (no gap: what waits for one is another matter)
    s.in_order = true;
    let age = 30_000;
    for n in 0..N {
        let c = &mut s.core(n).cfg;
        (c.retention_bytes, c.retention_ms) = (None, Some(age));
        c.keeps = [].into();
    }
    s.keeps = None;
    // (one that waited at a gap is as old as when it showed: it would be kept)
    s.in_order = true;
    for i in 0..10_000 {
        turn(&mut s);
        if i % 10 == 0 {
            s.append(0);
        }
        let past = s.now.saturating_sub(age + age / 50);
        let leader = (0..N).find(|&n| s.core(n).leads());
        let left = leader.and_then(|n| s.core(n).wal.retire(None, Some(past)));
        assert_eq!(left, None, "turn {i}: it holds on to what is past its age");
    }
    assert!(s.core(0).table.left.oldest > 1, "nothing went");
}

/// Why: a file may hold only what waited at a gap, with nothing that streams keep. Taken for kept data, it
/// had what an operator set to go by its age stay a quarter longer.
#[test]
fn a_file_with_nothing_kept_holds_nothing_past_its_age() {
    let mut s = Sim::new(2);
    let age = 30_000;
    for n in 0..N {
        let c = &mut s.core(n).cfg;
        (c.retention_bytes, c.retention_ms) = (None, Some(age));
        c.keeps = [].into();
    }
    s.keeps = None;
    let mut looked = 0;
    for i in 0..10_000 {
        turn(&mut s);
        if i % 10 == 0 {
            s.append(0);
        }
        let now = s.now;
        let Some(n) = (0..N).find(|&n| s.core(n).leads()) else {
            continue;
        };
        let c = s.core(n);
        let empty = c.segs.old().is_some_and(|o| o.batches == 0);
        let past = c.wal.retire(None, Some(now.saturating_sub(age)));
        let may = |to: u64| to > c.table.left.oldest && to <= c.snapped + 1;
        if empty && past.is_some_and(may) {
            assert!(c.over(now).is_some(), "turn {i}: {past:?} is past its age");
            looked += 1;
        }
    }
    assert!(looked > 0, "no file of what is kept");
}

/// A cell whose age limit is `age`, with a few batches. Its nodes' clocks run at 6 ms a `turn`, their ticks
/// at 10.
fn quiet(age: u64) -> (Sim, u64) {
    let mut s = Sim::new(2);
    s.keeps = None;
    (0..N).for_each(|n| ages(&mut s, n, age));
    while (0..N).any(|n| s.core(n).applied < 20) {
        turn(&mut s);
        s.append(0);
    }
    let last = (0..N).map(|n| s.core(n).wal.store.last()).max().unwrap();
    (s, last)
}

fn ages(s: &mut Sim, n: u32, age: u64) {
    let c = &mut s.core(n).cfg;
    (c.retention_bytes, c.retention_ms) = (None, Some(age));
    c.keeps = [].into();
    // (and nothing but age ends a segment)
    c.segment = (usize::MAX, u64::MAX);
}

/// Why: an age limit is how long what an operator is asked to forget may last. A quiet cell never fills a
/// segment, and would keep it for ever; so would one whose nodes start again before a segment ends by
/// their ticks, for its first entry is a leader's, with no time.
#[test]
fn what_is_past_its_age_goes_from_a_quiet_cell_s_disks() {
    let age = 60_000;
    for restarts in [false, true] {
        let (mut s, last) = quiet(age);
        let (from, mut i) = (s.now, 0);
        while s.now < from + age * 5 / 4 + age / 10 {
            turn(&mut s);
            i += 1;
            // (each is up for 10 s, and a segment ends after 15)
            if restarts && i % 333 == 0 {
                let n = (i / 333 % 3) as u32;
                s.stop(n);
                s.start(n);
                ages(&mut s, n, age);
            }
        }
        for n in 0..N {
            let first = s.core(n).wal.store.first();
            assert!(
                first > last,
                "{restarts}: node {n} has entry {first} of {last}"
            );
        }
    }
}

/// Why: a drop names an end of the leader's segments. A node that ended its own later has an entry past that
/// in it, and lets go of nothing; in a quiet cell there would be no drop after it.
#[test]
fn a_node_that_ended_its_segment_late_lets_go_of_it_with_the_next() {
    let age = 60_000;
    let (mut s, last) = quiet(age);
    let lead = (0..N).find(|&n| s.core(n).leads()).unwrap();
    let late = (lead + 1) % N;
    ages(&mut s, late, 2 * age);
    let from = s.now;
    let ended = |s: &mut Sim, n| !s.core(n).wal.sealed().is_empty();
    while !ended(&mut s, lead) {
        turn(&mut s);
    }
    assert!(!ended(&mut s, late));
    // (as a new leader's)
    let r = s.core(lead).raft.as_mut().unwrap();
    r.propose(vec![], vec![]).unwrap();
    while s.now < from + age * 3 / 2 {
        turn(&mut s);
    }
    assert!(s.core(lead).wal.store.first() > last);
    assert!(s.core(late).wal.store.first() <= last, "it was not late");
    while s.now < from + 3 * age {
        turn(&mut s);
    }
    assert!(s.core(late).wal.store.first() > last, "it holds on to it");
}

/// Why: a disk that said it synced a snapshot and did not has let go of the log before it. The entries
/// between are nowhere on it: its node is to say so, not to fall over in Raft at each start.
#[test]
fn a_log_that_starts_past_the_snapshot_there_is_is_said_to() {
    let (mut s, last) = quiet(60_000);
    while s.core(0).wal.store.first() <= last {
        turn(&mut s);
    }
    s.stop(0);
    let dir = s.cfg(0).dir;
    let snaps = seg::list(&dir, "snap").unwrap();
    assert!(!snaps.is_empty());
    for n in snaps {
        std::fs::remove_file(seg::name(&dir, "snap", n)).unwrap();
    }
    let e = Core::<Req>::open(s.cfg(0), 8).err().unwrap();
    let says = "corrupt: the log starts after the newest snapshot ends, at entry 0";
    assert!(e.to_string().starts_with(says), "{e:#}");
}

/// Why: a segment's age is that of the first in it. Were it the last's, a stream written to now and then
/// would keep all it ever had.
#[test]
fn a_segment_that_is_written_to_now_and_then_ends_by_its_first() {
    let age = 60_000;
    let (mut s, last) = quiet(age);
    let (from, mut i) = (s.now, 0);
    while s.now < from + 2 * age {
        turn(&mut s);
        i += 1;
        // (less than a segment of the log in all, and one before each could end by its last)
        if i % 1000 == 0 {
            s.append(0);
        }
    }
    for n in 0..N {
        let first = s.core(n).wal.store.first();
        assert!(first > last, "node {n} has entry {first} of {last}");
    }
}

/// Why: what the archive has is an entry. Ended a segment for, it would be snapshotted, and stored, and
/// said again: a quiet cell with an archive would never rest.
#[test]
fn no_segment_ends_for_what_the_archive_has() {
    let entry = |kinds: &[Kind]| {
        let mut b = vec![0; op::GROUP_HEAD];
        kinds.iter().for_each(|&k| op::put(&mut b, k, 0, 0, &[]));
        b
    };
    for (kinds, it_ends) in [
        (&[Kind::Stored][..], false),
        (&[Kind::Stored, Kind::Again], false),
        (&[], false),
        (&[Kind::Drop], true),
        (&[Kind::Stored, Kind::Append], true),
    ] {
        assert_eq!(lasts(&entry(kinds)), it_ends, "{kinds:?}");
    }
}

/// Why: a node says how much another needs to have free for a copy of it, which starts at the segment being
/// filled, and one that is left free, of a cell that has no other yet.
#[test]
fn a_new_cell_says_that_a_copy_takes_two_segments() {
    let mut s = Sim::new(2);
    let c = s.core(0);
    assert_eq!(c.wal.sealed().len(), 0);
    assert!(c.say().whole >= (256 << 10) + 2 * c.cfg.log.segment_size);
}

/// Why: a cell that nobody writes to is to rest, but for one drop in its age.
#[test]
fn a_quiet_cell_ends_a_segment_once_in_its_age() {
    let age = 60_000;
    let (mut s, _) = quiet(age);
    let (from, was) = (s.now, s.core(0).wal.store.last());
    while s.now < from + 10 * age {
        turn(&mut s);
    }
    let more = s.core(0).wal.store.last() - was;
    assert!(
        (5..=20).contains(&more),
        "{more} entries in ten times its age"
    );
}

/// Why: an operator is told how long data may stay past its age. It counts from when readers could
/// first see a batch: one that waited at a gap for most of the age is there a whole one more, and is
/// gone a quarter after that. One that waits longer than the age is forgotten, by the same quarter:
/// the two together are the longest that any batch stays.
#[test]
fn an_age_counts_from_when_a_batch_could_be_read() {
    let mut s = Sim::new(1);
    let age = 30_000;
    for n in 0..N {
        let c = &mut s.core(n).cfg;
        (c.retention_bytes, c.retention_ms) = (None, Some(age));
    }
    (0..500).for_each(|_| turn(&mut s));
    let put = |s: &mut Sim, w: &str, first| s.offer(0, "s0".into(), w.into(), first);
    // (batch 0 of `w0` comes late, that of `w1` never)
    put(&mut s, "w0", 1);
    put(&mut s, "w1", 1);
    let (from, mut other) = (s.now, 0);
    let (mut shown, mut gone, mut forgot) = (None, None, None);
    for i in 0..30_000 {
        turn(&mut s);
        if i % 10 == 0 {
            s.offer(0, "s1".into(), "w0".into(), other);
            other += 1;
        }
        if s.now >= from + age * 9 / 10 && shown.is_none() {
            put(&mut s, "w0", 0);
        }
        let now = s.now;
        let table = &s.core(0).table;
        let Some(t) = table.get("s0") else { continue };
        let log = |w| t.log_of(w, 1);
        if log("w0").is_some_and(|l| l.next == 2) {
            shown.get_or_insert(now);
        }
        if shown.is_some() && log("w0").is_none_or(|l| l.newest.idx < table.left.oldest) {
            gone.get_or_insert(now);
        }
        if log("w1").is_some_and(|l| l.held.is_empty()) {
            forgot.get_or_insert(now);
        }
    }
    // (what a segment takes to fill, and the drop to be applied)
    let past = age * 5 / 4 + age / 10;
    let (shown, gone, forgot) = (shown.unwrap(), gone.unwrap(), forgot.unwrap());
    assert!((age..past).contains(&(gone - shown)), "{}", gone - shown);
    assert!((age..past).contains(&(forgot - from)), "{}", forgot - from);
}

/// Why: a class that keeps too much for the cap has all classes keep half, and what that takes does
/// not come back. Batches of another stream that are in the file of what is kept only since they
/// waited at a gap, and go with the next drops, are not what any class keeps.
#[test]
fn batches_that_waited_have_no_other_stream_keep_less() {
    let mut s = Sim::new(1);
    for n in 0..N {
        let c = &mut s.core(n).cfg;
        (c.retention_bytes, c.retention_ms) = (Some(40 << 10), None);
        c.keeps = [("s1".to_string(), Some((8 << 10, None)))].into();
    }
    (0..500).for_each(|_| turn(&mut s));
    let put = |s: &mut Sim, stream: &str, first| {
        s.offer(0, stream.into(), "w0".into(), first);
        (0..4).for_each(|_| turn(s));
    };
    (0..150).for_each(|i| put(&mut s, "s1", i));
    // (the first of `s0` comes last, and shows them all)
    (1..70).for_each(|i| put(&mut s, "s0", i));
    put(&mut s, "s0", 0);
    let mut kept = 0;
    for i in 0..600 {
        put(&mut s, "s2", i);
        let c = s.core(0);
        kept = kept.max(c.segs.old_len());
        assert_eq!(
            c.table.left.limits.last().map_or(0, |l| l.1.halved),
            0,
            "{i}"
        );
    }
    assert!(kept > 20 << 10, "{kept}: none of them was in the file");
}

/// Another byte in entry `at` of node `n`'s log, in its file.
fn rot(s: &Sim, n: u32, at: u64) {
    let c = s.nodes[n as usize].core.as_ref().unwrap();
    let e = c.wal.store.whole(at).unwrap().unwrap().data;
    let mut hurt = 0;
    for f in std::fs::read_dir(s.cfg(n).log.dir).unwrap() {
        let p = f.unwrap().path();
        if !p.is_file() {
            continue;
        }
        let mut b = std::fs::read(&p).unwrap();
        // (a term's end may have written it twice)
        while let Some(i) = b.windows(e.len()).position(|w| w == &e[..]) {
            b[i + e.len() - 1] ^= 1;
            hurt += 1;
        }
        std::fs::write(&p, &b).unwrap();
    }
    assert!(hurt > 0);
    assert!(c.wal.store.entry(at).is_err());
}

/// A node that started again and has entries to apply, its number and the leader's; and where the
/// first is, and the last that it knows to be committed.
fn behind() -> (Sim, [u32; 2], [u64; 2]) {
    let (mut s, l) = aged();
    let n = (l + 1) % N;
    s.stop(n);
    s.start(n);
    let c = s.core(n);
    c.unheard.clear(); // (as if the others had said that its log is as new as theirs)
    let committed = c.raft.as_ref().unwrap().raft.raft_log.committed;
    let of = [c.applied + 1, committed];
    assert!(of[0] < of[1], "{of:?}");
    (s, [n, l], of)
}

/// Why: Raft ends the process at an entry it is to hand out that does not read, so the node looks
/// first. One that stops reading between the two looks is handed out as it was at the first.
#[test]
fn an_entry_that_was_looked_at_is_handed_out_though_it_rots() {
    let (mut s, [n, _], [next, _]) = behind();
    s.core(n).wal.store.look(next).unwrap();
    rot(&s, n, next);
    let r = s.core(n).raft.as_mut().unwrap();
    let of: Vec<u64> = (r.ready().take_committed_entries().iter())
        .map(|e| e.index)
        .collect();
    assert_eq!(of[0], next);
}

/// Why: Raft reads what a node has not applied before it asks for votes, and ends the process at
/// one that does not read. A leader that goes gives the lead to who may have one.
#[test]
fn a_lead_offered_to_a_node_with_an_entry_that_does_not_read_ends_no_node() {
    // (one whose entries read takes it at once)
    for (rots, state) in [
        (true, raft::StateRole::Follower),
        (false, raft::StateRole::Candidate),
    ] {
        let (mut s, [n, l], [next, _]) = behind();
        if rots {
            rot(&s, n, next);
        }
        let (from, c) = (s.core(l).me, s.core(n));
        let mut m = Message::default();
        m.set_msg_type(MessageType::MsgTimeoutNow);
        (m.from, m.to, m.term) = (from, c.me, c.term());
        c.heard(
            l,
            Peer::Raft(Box::new(m), 0, 0, Shows::default()),
            &mut Out::default(),
        )
        .unwrap();
        assert_eq!(c.raft.as_ref().unwrap().raft.state, state);
    }
}

/// Why: the same, of the entries that the answer to its question for votes says are committed.
#[test]
fn an_answer_that_commits_an_entry_that_does_not_read_ends_no_node() {
    // (and one that reads is committed)
    for rots in [true, false] {
        let (mut s, [n, l], [_, committed]) = behind();
        let (from, c) = (s.core(l).me, s.core(n));
        let last = c.wal.store.last();
        assert!(committed < last, "{committed} {last}");
        c.raft.as_mut().unwrap().campaign().unwrap();
        let mut m = Message::default();
        m.set_msg_type(MessageType::MsgRequestPreVoteResponse);
        (m.from, m.to, m.term, m.reject) = (from, c.me, c.term(), true);
        (m.commit, m.commit_term) = (last, c.wal.store.term_of(last).unwrap());
        // (a number that no log has is not looked for: it would take for ever)
        let mut far = m.clone();
        far.commit = u64::MAX;
        c.heard(
            l,
            Peer::Raft(Box::new(far), 0, 0, Shows::default()),
            &mut Out::default(),
        )
        .unwrap();
        let at = |s: &mut Sim| s.core(n).raft.as_ref().unwrap().raft.raft_log.committed;
        assert_eq!(at(&mut s), committed);
        if rots {
            rot(&s, n, committed + 1);
        }
        let c = s.core(n);
        c.heard(
            l,
            Peer::Raft(Box::new(m), 0, 0, Shows::default()),
            &mut Out::default(),
        )
        .unwrap();
        assert_eq!(at(&mut s), if rots { committed } else { last });
    }
}

/// Why: an entry that rotted on one node's disk is on its peers': the node asks them for it and
/// goes on, when it starts and when it seals, and does not stop at it at every start.
#[test]
fn an_entry_that_does_not_read_is_had_from_a_peer() {
    let mut s = Sim::new(2); // (an even one: with no retention)
    s.fill = 100_000;
    for n in 0..N {
        s.core(n).cfg.segment.0 = s.fill;
    }
    let settle = |s: &mut Sim| {
        s.quiet = true;
        for i in 0.. {
            // (the little that a node may have with its leader here takes a way there and back each time)
            assert!(i < 120_000, "it did not come together");
            s.step(false);
            if s.whole() && s.answered() {
                break;
            }
        }
        s.quiet = false;
    };
    for _ in 0..12_000 {
        s.step(false);
    }
    settle(&mut s);
    let last = s.core(1).applied;
    assert_eq!(s.core(1).snapped, 0);
    let ops = |s: &mut Sim, from: u64| {
        let store = s.core(1).wal.store.clone();
        let is = |i: &u64| store.entry(*i).unwrap().is_some_and(|b| b.len() > 60);
        (from..).find(is).unwrap()
    };
    let (a, b) = (ops(&mut s, last / 4), ops(&mut s, last / 3));
    rot(&s, 1, a);
    s.stop(1);
    s.start(1);
    settle(&mut s);
    assert!(s.core(1).applied >= last && s.core(1).wal.store.entry(a).is_ok());
    rot(&s, 1, b);
    s.unread = true;
    s.core(1).cfg.segment.0 = 1;
    for i in 0.. {
        assert!(i < 40_000, "it did not seal");
        s.step(false);
        if s.core(1).snapped >= last {
            break;
        }
    }
    assert!(s.core(1).wal.store.entry(b).is_ok());
    s.unread = false;
    settle(&mut s);
}

// ---- how soon there is a leader again (crates/models/src/failover.rs) ----

impl Sim {
    /// Every message between the nodes `of` arrives, and those sent in answer.
    fn arrive(&mut self, of: &[u32]) {
        for turns in 0.. {
            assert!(turns < 100_000, "a node turns round and round");
            let full = |l: &&(u32, u32)| !self.links[l].is_empty();
            let mut links: Vec<_> = self.links.keys().filter(full).copied().collect();
            links.retain(|(a, b)| of.contains(a) && of.contains(b));
            links.sort_unstable();
            let mut due = of.to_vec();
            due.retain(|&n| self.core(n).due());
            if links.is_empty() && due.is_empty() {
                return;
            }
            let i = self.rng.random_range(0..links.len() + due.len());
            match links.get(i) {
                Some(&(from, to)) => {
                    self.deliver(from, to);
                    self.round(to, false);
                }
                None => self.round(due[i - links.len()], false),
            }
        }
    }

    /// One tick of each of the nodes `of`, in any order, a message taking less.
    fn beat(&mut self, of: &[u32]) {
        self.now += 10;
        let first = self.rng.random_range(0..of.len());
        for i in 0..of.len() {
            let (n, now) = (of[(first + i) % of.len()], self.now);
            let (seed, term) = (self.seed, self.core(n).term());
            let draw = format!("{seed} {n} {term}");
            self.core(n)
                .election(xxhash_rust::xxh3::xxh3_64(draw.as_bytes()));
            self.core(n).tick(now);
            let said = self.core(n).say();
            let news = self.core(n).news(&said).to_vec();
            if self.news.insert(n, news.clone()).is_some_and(|w| w != news) {
                let others = (0..N).filter(|&m| m != n);
                others.for_each(|m| self.put(n, m, &Peer::Said(said.clone())));
            }
            self.round(n, false);
            if self.rng.random() {
                self.arrive(of);
            }
        }
        self.arrive(of);
    }

    fn leads(&mut self, of: &[u32]) -> Option<u32> {
        of.iter().copied().find(|&n| self.core(n).leads())
    }

    /// What `n` is to Raft, and the ticks since it heard its leader or asked.
    fn state(&mut self, n: u32) -> (StateRole, usize) {
        let r = &self.core(n).raft.as_ref().unwrap().raft;
        (r.state, r.election_elapsed)
    }

    /// A cell in which everything is well, its leader, and the others.
    fn led(seed: u64) -> (Sim, u32, Vec<u32>) {
        let mut s = Sim::new(seed);
        let all: Vec<u32> = (0..N).collect();
        s.arrive(&all);
        (0..60).for_each(|_| s.beat(&all));
        let l = s.leads(&all).expect("a leader");
        for _ in 0..5 {
            s.append(l);
            s.beat(&all);
        }
        (s, l, all.into_iter().filter(|&n| n != l).collect())
    }

    /// The leader sends an entry that reaches one of the others alone, or none.
    fn uneven(&mut self, l: u32, rest: &[u32]) {
        self.append(l);
        self.round(l, false);
        match self.rng.random_range(0..3) {
            2 => {}
            i => {
                self.links.insert((l, rest[i]), VecDeque::new());
                while !self.links[&(l, rest[1 - i])].is_empty() {
                    self.deliver(l, rest[1 - i]);
                }
                self.round(rest[1 - i], false);
            }
        }
        rest.iter().for_each(|&n| {
            self.links.insert((l, n), VecDeque::new());
        });
    }
}

/// Why: every write of the cell waits for the next leader. A dead leader's links end at once, and
/// it is that, not the election's timer, which tells the others; whichever hears it first, and
/// whichever has more of the log, one of them leads by the next tick.
#[test]
fn a_dead_leader_is_replaced_by_the_next_tick() {
    for seed in 0..200 {
        let (mut s, l, mut rest) = Sim::led(seed * 2);
        s.uneven(l, &rest);
        let node = &mut s.nodes[l as usize];
        (node.core, node.out) = (None, Out::default());
        if s.rng.random() {
            rest.reverse();
        }
        for &n in &rest {
            s.core(n).lost(l);
            s.round(n, false);
            if s.rng.random() {
                s.arrive(&rest);
            }
        }
        s.arrive(&rest);
        if s.leads(&rest).is_none() {
            s.beat(&rest);
        }
        assert!(s.leads(&rest).is_some(), "seed {seed}");
    }
}

/// Why: a leader that heard only a peer whose clock is ahead stamped by it. If what is written once the
/// clocks agree again were stamped no earlier, no age would take anything till that time comes.
#[test]
fn a_time_that_was_ahead_is_over_with_the_next_entry() {
    let (mut s, l, _) = Sim::led(1);
    let now = s.now;
    s.now += 3_600_000;
    s.append(l);
    (0..3).for_each(|_| s.beat(&[0, 1, 2]));
    assert!(s.core(l).table.left.ms >= now + 3_600_000);
    s.now = now;
    s.append(l);
    (0..3).for_each(|_| s.beat(&[0, 1, 2]));
    for n in 0..N {
        assert!(s.core(n).table.left.ms < now + 1000);
    }
}

/// Whom leader `l` hands the lead to.
fn handed(s: &mut Sim, l: u32) -> Option<u32> {
    let r = &s.core(l).raft.as_ref().unwrap().raft;
    r.lead_transferee.map(node_of)
}

/// Why: a copy that ends before it is refused, so it is to be the last entry, not one before.
#[test]
fn a_node_s_newest_entry_is_its_log_s_last() {
    let (mut s, l, _) = Sim::led(1);
    let c = s.core(l);
    let log = &c.raft.as_ref().unwrap().raft.raft_log;
    let last = (log.last_term(), log.last_index());
    assert!(last.0 > 0 && last.1 > 5);
    assert_eq!(c.newest(), last);
}

/// Why: a node may be to stop, or short of room, as it comes to lead: it hands the lead over before it
/// wrote anything. What another gives it meanwhile is given to it as this leader, and is written if it
/// leads on: it is no leader's before it, to be thrown away.
#[test]
fn a_write_given_to_a_new_leader_that_hands_over_in_vain_is_written() {
    for seed in 0..20 {
        let (mut s, l, _) = Sim::led(seed);
        s.core(l).hand_over();
        let new = handed(&mut s, l).unwrap();
        // (till it leads, and no further)
        while !s.core(new).leads() {
            for n in 0..N {
                s.round(n, false);
            }
            for (a, b) in [(l, new), (new, l), (new, 3 - l - new), (3 - l - new, new)] {
                if !s.core(new).leads() {
                    s.deliver(a, b);
                }
            }
        }
        let term = s.core(new).term();
        assert!(s.core(new).hand_over());
        let hung = handed(&mut s, new).unwrap();
        let f = 3 - new - hung;
        s.append(f);
        (0..ELECTION_TICKS + 5).for_each(|_| s.beat(&[new, f]));
        assert_eq!((s.core(new).leads(), s.core(new).term()), (true, term));
        assert_eq!(s.core(f).waits().0, 0, "seed {seed}");
    }
}

/// Why: a node that is to stop hands the lead over, and who is to take it may hang. The leader takes
/// no write meanwhile, and leads on after: what was given to it is still to be written, for the
/// node that passed it on knows of no other leader and gives it no second time.
#[test]
fn a_write_given_to_a_leader_that_hands_over_in_vain_is_written() {
    for seed in 0..20 {
        let (mut s, l, _) = Sim::led(seed);
        // (a write has the thread turn at once, at the leader and at who passes it on)
        for n in [l, (l + 1) % 3] {
            s.beat(&[0, 1, 2]);
            assert!(!s.core(n).due(), "seed {seed}: {n}");
            s.append(n);
            assert!(s.core(n).due(), "seed {seed}: {n}");
            s.beat(&[0, 1, 2]);
        }
        (0..3).for_each(|_| s.beat(&[0, 1, 2]));
        let term = s.core(l).term();
        assert!(s.core(l).hand_over());
        let hung = handed(&mut s, l).unwrap();
        let f = 3 - l - hung;
        s.append(l);
        s.delete(l);
        s.append(f);
        s.beat(&[l, f]);
        // (none is said to be not known, and the thread does not turn round and round)
        assert_eq!((s.core(l).waits().0, s.core(f).waits().0), (2, 1));
        assert!(!s.core(l).due());
        (0..ELECTION_TICKS + 3).for_each(|_| s.beat(&[l, f]));
        assert_eq!((s.core(l).leads(), s.core(l).term()), (true, term));
        assert_eq!((s.core(l).waits().0, s.core(f).waits().0), (0, 0));
        // and at once if the link to it breaks
        let (mut s, l, _) = Sim::led(seed);
        s.core(l).hand_over();
        let gone = handed(&mut s, l).unwrap();
        s.append(l);
        s.core(l).lost(gone);
        s.beat(&[l, 3 - l - gone]);
        assert_eq!(s.core(l).waits().0, 0);
    }
}

/// Why: a node that starts again is linked a tenth of a second later. Its leader had clients told
/// meanwhile that the disks are full, and to try again. They wait, as they do for a leader. But with
/// a peer that is away for good and the other's disk full, an operator is to hear of the disk.
#[test]
fn a_peer_that_is_just_away_is_not_one_with_a_full_disk() {
    let (mut s, l, _) = Sim::led(1);
    let (full, away) = ((l + 1) % 3, (l + 2) % 3);
    s.core(l).peers.get_mut(&full).unwrap().spare = -(1 << 40);
    let takes = |s: &mut Sim| {
        s.core(l).has(Some(1 << 40), u64::MAX, 0);
        s.core(l).takes()
    };
    assert!(takes(&mut s));
    let back = s.core(l).peers[&away].clone();
    s.core(l).lost(away);
    assert!(takes(&mut s));
    // (but its own disk it knows, to the byte: the others are told, and take nothing that it would let go of)
    s.core(l).peers.get_mut(&full).unwrap().spare = 1 << 40;
    let least = (1 << 40) - s.core(l).spare as u64;
    for (free, open) in [(least + 1, true), (least, false)] {
        s.core(l).has(Some(free), u64::MAX, 0);
        assert_eq!(s.core(l).open, open);
    }
    s.core(l).peers.get_mut(&full).unwrap().spare = -(1 << 40);
    for _ in 0..AWAY {
        s.beat(&[l, full]);
        s.core(l).peers.get_mut(&full).unwrap().spare = -(1 << 40);
    }
    assert!(s.core(l).leads() && !takes(&mut s));
    s.core(l).peers.insert(away, back);
    assert!(takes(&mut s));
    // (and one known to be full closes it at once)
    s.core(l).peers.get_mut(&away).unwrap().spare = -(1 << 40);
    assert!(!takes(&mut s));
}

/// Why: writes that come while nobody knows whether a disk is full are not to take what is kept for the
/// drop that frees one. One disk is a little short, and the other's node away: they wait for what that
/// one says, and are not logged if it has no more room, nor if it does not come back.
#[test]
fn a_write_that_waits_for_a_peer_takes_no_room_that_is_kept() {
    for back in [Some(-1), Some(1 << 40), None] {
        let (mut s, l, _) = Sim::led(1);
        let (short, away) = ((l + 1) % 3, (l + 2) % 3);
        let was = s.core(l).peers[&away].clone();
        let band = -(s.core(l).small() as i64) / 2;
        let turn = |s: &mut Sim| {
            s.core(l).peers.get_mut(&short).unwrap().spare = band;
            s.core(l).has(Some(1 << 40), u64::MAX, 0);
            s.round(l, false);
            s.core(l).last()
        };
        let last = turn(&mut s);
        s.core(l).lost(away);
        assert_eq!(turn(&mut s), last);
        assert!(s.core(l).takes());
        // (the thread turns more often than it looks at the disks)
        s.append(l);
        s.round(l, false);
        assert_eq!(s.core(l).last(), last);
        assert_eq!(turn(&mut s), last);
        // (nor does it come with what is let through)
        s.core(l).stored(0, 0);
        s.append(l);
        s.round(l, false);
        assert_eq!(s.core(l).last(), last + 1);
        let last = last + 1;
        assert!(s.core(l).waits().1 > 0);
        match back {
            Some(spare) => {
                let said = Said {
                    spare,
                    ..was.clone()
                };
                s.core(l).peers.insert(away, said);
            }
            None => s.core(l).ticks += AWAY,
        }
        let room = back.is_some_and(|spare| spare > 0);
        // (two groups, for what was let through was between them)
        assert_eq!(turn(&mut s), last + 2 * room as u64, "{back:?}");
        assert_eq!((s.core(l).takes(), s.core(l).waits().1), (room, 0));
        // (nor one that came in the turn in which the guess ends)
        s.core(l).lost(away);
        s.core(l).sure = s.core(l).ticks;
        let last = turn(&mut s);
        assert!(s.core(l).takes());
        s.append(l);
        match back {
            Some(_) => {
                _ = s.core(l).peers.insert(
                    away,
                    Said {
                        spare: -1,
                        ..was.clone()
                    },
                )
            }
            None => s.core(l).ticks += AWAY,
        }
        assert_eq!(turn(&mut s), last, "{back:?}");
        // (what comes after that goes by the rules there were: a delete may take of it)
        s.core(l).peers.insert(away, Said { spare: -1, ..was });
        turn(&mut s);
        let last = s.core(l).last();
        s.delete(l);
        assert_eq!(turn(&mut s), last + 1, "{back:?}");
    }
}

/// Why: more may be let in while nobody knows of a disk than a leader is given at once. What waits behind that
/// is not to take the room that is kept either, once the first of it was let go of.
#[test]
fn what_waits_behind_a_write_that_waits_for_a_peer_takes_no_room_that_is_kept() {
    let (mut s, l, _) = Sim::led(1);
    let (short, away) = ((l + 1) % 3, (l + 2) % 3);
    let back = Said {
        spare: -1,
        ..s.core(l).peers[&away].clone()
    };
    let band = -(s.core(l).small() as i64) / 2;
    let turn = |s: &mut Sim| {
        s.core(l).peers.get_mut(&short).unwrap().spare = band;
        s.core(l).has(Some(1 << 40), u64::MAX, 0);
        s.round(l, false);
        s.core(l).last()
    };
    s.core(l).lost(away);
    let last = turn(&mut s);
    while s.core(l).own.is_empty() {
        assert!(s.core(l).takes());
        (0..10).for_each(|_| s.append(l));
        assert_eq!(turn(&mut s), last);
    }
    s.core(l).peers.insert(away, back);
    while !s.core(l).own.is_empty() {
        assert_eq!(turn(&mut s), last);
    }
    assert_eq!(turn(&mut s), last);
    s.delete(l);
    assert_eq!(turn(&mut s), last + 1);
}

/// Why: a cell whose disks are short for hours takes deletes and positions still. A node of it that
/// starts again is away for a moment: they wait for it, however long ago a write had room, but not
/// for as long as it is away, for others go on sending.
#[test]
fn a_delete_waits_for_a_peer_that_is_just_away_though_the_cell_is_shut() {
    let (mut s, l, _) = Sim::led(1);
    let (short, full) = ((l + 1) % 3, (l + 2) % 3);
    let turn = |s: &mut Sim, short_there: Option<&Said>| {
        s.core(l).lost(short);
        if let Some(p) = short_there {
            s.core(l).peers.insert(short, p.clone());
        }
        s.core(l).peers.get_mut(&full).unwrap().spare = -(1 << 40);
        s.core(l).ticks += 1;
        s.core(l).has(Some(1 << 40), u64::MAX, 0);
        s.round(l, false);
        s.core(l).last()
    };
    let there = Said {
        spare: -(s.core(l).small() as i64) / 2,
        ..s.core(l).peers[&short].clone()
    };
    let last = (0..3 * AWAY).map(|_| turn(&mut s, Some(&there))).last();
    assert!(!s.core(l).takes());
    s.delete(l);
    assert_eq!(turn(&mut s, None), last.unwrap());
    assert!(s.core(l).waits().1 > 0);
    assert_eq!(turn(&mut s, Some(&there)), last.unwrap() + 1);
    s.delete(l);
    (0..AWAY - 1).for_each(|_| _ = turn(&mut s, None));
    assert!(s.core(l).waits().1 > 0);
    turn(&mut s, None);
    assert_eq!(s.core(l).waits().1, 0);
}

/// Why: the lead is to come to a node that takes it, soon: not to one that hangs again and again,
/// nor to and fro between two that are both to stop.
#[test]
fn the_lead_comes_to_a_node_that_stays() {
    for seed in 0..20 {
        let (mut s, l, _) = Sim::led(seed);
        s.core(l).hand_over();
        let hung = handed(&mut s, l).unwrap();
        let f = 3 - l - hung;
        for _ in 0..2 * ELECTION_TICKS {
            s.core(l).hand_over();
            s.beat(&[l, f]);
        }
        assert!(s.core(f).leads(), "seed {seed}: {hung} hangs");

        let (mut s, l, _) = Sim::led(seed);
        s.core(l).hand_over();
        let too = handed(&mut s, l).unwrap();
        let stays = 3 - l - too;
        for _ in 0..10 {
            [l, too].iter().for_each(|&n| _ = s.core(n).hand_over());
            s.beat(&[0, 1, 2]);
        }
        assert!(s.core(stays).leads(), "seed {seed}: {l} and {too} stop");
    }
}

/// Why: a node that leads, and was paused while the others went on without it, wakes to a client's
/// list first, and to what its peers sent before after that: a list said to be whole lacked the
/// newest streams. What a peer said of a question asked before the pause is no answer to one asked
/// after it, though the first was asked again meanwhile and is behind the second in Raft's queue
/// (the model's `new_name`; `flush` checks `ReadsAcked`).
#[test]
fn a_leader_that_was_paused_answers_by_nothing_said_before() {
    for seed in 0..20 {
        let (mut s, l, rest) = Sim::led(seed * 2);
        // one of the others asks, both say yes to the leader, and it asks again, as every 20 ms
        s.ask(rest[0], 1);
        s.round(rest[0], false);
        while !s.links[&(rest[0], l)].is_empty() {
            s.deliver(rest[0], l);
        }
        s.round(l, false);
        for &n in &rest {
            while !s.links[&(l, n)].is_empty() {
                s.deliver(l, n);
            }
            s.round(n, false);
        }
        s.ask(rest[0], 1);
        s.round(rest[0], false);
        // the leader is paused: the others have a new one, and more is acknowledged
        let had = s.newest_ack;
        let sent = [0, 1].map(|i| s.links[&(rest[i], l)].len());
        while s.leads(&rest).is_none() {
            s.beat(&rest);
        }
        let new = s.leads(&rest).unwrap();
        for _ in 0..5 {
            s.append(new);
            s.beat(&rest);
        }
        assert!(s.newest_ack > had, "seed {seed}");
        // it goes on: a client's question, and then what the peers said, the oldest first
        assert!(s.core(l).leads());
        s.ask(l, 2);
        for (&n, sent) in rest.iter().zip(sent) {
            (0..sent).for_each(|_| s.deliver(n, l));
        }
        s.round(l, false);
        // and it is answered once it is asked again
        let met = s.met;
        s.arrive(&[0, 1, 2]);
        s.ask(l, 2);
        s.round(l, false);
        s.beat(&[0, 1, 2]);
        assert!(s.met > met, "seed {seed}");
    }
}

/// Why: a leader whose machine is gone ends no link: its silence tells, and a few ticks of it.
#[test]
fn a_silent_leader_is_replaced_within_a_few_ticks() {
    for seed in 0..200 {
        let (mut s, l, rest) = Sim::led(seed * 2);
        s.uneven(l, &rest);
        let mut beats = 0;
        while s.leads(&rest).is_none() {
            beats += 1;
            assert!(beats <= PATIENCE + 1, "seed {seed}");
            s.beat(&rest);
        }
    }
}

/// Why: a leader at a slow disk is silent and not dead. A cell that took it for dead every time
/// would elect for ever and write nothing.
#[test]
fn slow_leaders_are_waited_for_once_they_were_taken_for_dead() {
    for seed in 0..200 {
        let (mut s, mut l, _) = Sim::led(seed * 2);
        let all: Vec<u32> = (0..N).collect();
        let mut changes = 0;
        for _ in 0..30 {
            let rest: Vec<u32> = all.iter().copied().filter(|&n| n != l).collect();
            (0..PATIENCE + 2).for_each(|_| s.beat(&rest));
            let mut without = 0;
            for _ in 0..10 {
                s.beat(&all);
                without += s.leads(&all).is_none() as usize;
            }
            while s.leads(&all).is_none() {
                without += 1;
                s.beat(&all);
            }
            // (Raft's own timer would take twice that)
            assert!(without <= ELECTION_TICKS, "seed {seed}: {without}");
            let now = s.leads(&all).expect("a leader");
            changes += (now != l) as usize;
            l = now;
        }
        // (three nodes, each wrong twice at most: 4 ticks, 8, 15)
        assert!((1..=6).contains(&changes), "seed {seed}: {changes}");
    }
}

/// Why: one link that breaks is no dead leader: the node at its other end asks, and the one that
/// hears the leader says nothing, so that the cell writes on.
#[test]
fn a_link_that_breaks_takes_no_leader_down() {
    for seed in 0..200 {
        let (mut s, l, rest) = Sim::led(seed * 2);
        let all: Vec<u32> = (0..N).collect();
        let term = s.core(l).term();
        // (the one between the two that follow says nothing of the leader)
        s.cut(rest[0], rest[1]);
        assert!(rest.iter().all(|&n| s.core(n).leader() == Some(l)));
        s.connect(rest[0], rest[1]);
        for n in rest {
            s.cut(l, n);
            s.round(n, false);
            (0..s.rng.random_range(0..12)).for_each(|_| s.beat(&all));
            s.connect(l, n);
            (0..20).for_each(|_| s.beat(&all));
            assert!(s.core(l).leads(), "seed {seed}");
            assert_eq!((s.core(n).term(), s.core(n).leader()), (term, Some(l)));
        }
    }
}

/// Why: and one that is as slow as Raft's own timer is long: nodes whose patience ends where the
/// spells do would change leaders at every one.
#[test]
fn leaders_as_slow_as_rafts_timer_are_waited_for_too() {
    for seed in 0..10 {
        let (mut s, mut l, _) = Sim::led(seed * 2);
        let all: Vec<u32> = (0..N).collect();
        let mut changes = 0;
        for _ in 0..100 {
            let rest: Vec<u32> = all.iter().copied().filter(|&n| n != l).collect();
            (0..ELECTION_TICKS + 1).for_each(|_| s.beat(&rest));
            (0..80).for_each(|_| s.beat(&all));
            let now = s.leads(&all).expect("a leader");
            changes += (now != l) as usize;
            l = now;
        }
        assert!(changes <= 20, "seed {seed}: {changes} of 100");
    }
}

/// Why: a slow leader that comes back in the middle of an election may take away the vote of the
/// one that was to give it, and step down. Whoever asked, for its newer log too, asks again.
#[test]
fn a_leader_back_in_the_middle_of_an_election_leaves_no_cell_without_one() {
    for seed in 0..4000 {
        let (mut s, l, rest) = Sim::led(seed * 2);
        let all: Vec<u32> = (0..N).collect();
        s.uneven(l, &rest);
        let n = PATIENCE + s.rng.random_range(0..3);
        (0..n).for_each(|_| s.beat(&rest));
        let mut without = 0;
        for _ in 0..4 {
            s.beat(&all);
            while s.leads(&all).is_none() {
                without += 1;
                s.beat(&all);
            }
        }
        assert!(without <= ELECTION_TICKS, "seed {seed}: {without}");
    }
}

/// Why: patience is what makes the next silent death a long one: only a leader that was slow
/// costs it, not one that died, and it comes back when all was well for long.
#[test]
fn only_a_slow_leader_makes_patient_and_not_for_ever() {
    let all: Vec<u32> = (0..N).collect();
    let (mut s, l, rest) = Sim::led(2);
    s.stop(l);
    (0..5).for_each(|_| s.beat(&rest));
    s.start(l);
    (0..20).for_each(|_| s.beat(&all));
    assert!(all.iter().all(|&n| s.core(n).patience == PATIENCE));
    let l = s.leads(&all).unwrap();
    let rest: Vec<u32> = all.iter().copied().filter(|&n| n != l).collect();
    (0..PATIENCE + 1).for_each(|_| s.beat(&rest));
    s.beat(&all);
    let n = rest[0];
    assert_eq!(s.core(n).patience, 2 * PATIENCE);
    (0..CALM - 10).for_each(|_| s.beat(&all));
    assert_eq!(s.core(n).patience, 2 * PATIENCE);
    (0..20).for_each(|_| s.beat(&all));
    assert_eq!(s.core(n).patience, 2 * PATIENCE - 1);
    (0..5 * CALM).for_each(|_| s.beat(&all));
    assert_eq!(s.core(n).patience, PATIENCE);
    // (more than Raft's timer, and one that died is missed for longer than without patience)
    let said = s.core(l).say();
    let c = s.core(n);
    for _ in 0..9 {
        c.doubted = Some((l, c.ticks));
        let said = Peer::Said(said.clone());
        c.heard(l, said, &mut Out::default()).unwrap();
    }
    assert_eq!(c.patience, MOST_PATIENCE);
}

/// Why: a leader that is silent for longer than anyone ever waits loses its place whatever the
/// patience. If its return made patient, the next silent leader would be replaced that much later,
/// and leaders that are frozen one after another each cost 200 ms and not 50.
#[test]
fn a_leader_gone_for_longer_than_anyone_waits_makes_nobody_patient() {
    let all: Vec<u32> = (0..N).collect();
    // (its links stay; `n` beats of the others without it, then it is back)
    let after = |seed, n| {
        let (mut s, l, rest) = Sim::led(seed);
        (0..n).for_each(|_| s.beat(&rest));
        (0..20).for_each(|_| s.beat(&all));
        [rest[0], rest[1], l].map(|n| s.core(n).patience)
    };
    for seed in 0..500 {
        // (its last word and its first may each be a tick off. And both know that it was slow: one
        // that was not told till later would take it for gone, and ask at the next stall)
        let slow = [2 * PATIENCE, 2 * PATIENCE, PATIENCE];
        assert_eq!(after(seed, MOST_PATIENCE - 3), slow);
        assert_eq!(after(seed, PATIENCE + 2), slow);
        assert_eq!(after(seed, MOST_PATIENCE + 1), [PATIENCE; 3]);
    }
    for seed in 0..50 {
        let (mut s, mut l, _) = Sim::led(seed);
        for _ in 0..10 {
            let rest: Vec<u32> = all.iter().copied().filter(|&n| n != l).collect();
            let mut beats = 0;
            while s.leads(&rest).is_none() {
                beats += 1;
                assert!(beats <= PATIENCE + 1, "seed {seed}");
                s.beat(&rest);
            }
            (0..150).for_each(|_| s.beat(&rest));
            (0..20).for_each(|_| s.beat(&all));
            l = s.leads(&all).expect("a leader");
        }
    }
}

/// Why: a node that lost its link and that nobody hears leaves it to Raft's timer, and does not
/// ask the other at every tick for ever; and one whose disk is gone is not waited for to ask.
#[test]
fn who_asks_and_for_how_long() {
    let (mut s, l, rest) = Sim::led(2);
    s.cut(l, rest[0]);
    s.round(rest[0], false);
    let asked: Vec<bool> = (0..3 * ELECTION_TICKS)
        .map(|_| {
            s.beat(&rest[..1]);
            s.state(rest[0]).1 == 0
        })
        .collect();
    let last = 2 * ELECTION_TICKS - 1;
    assert!(asked[..last].iter().all(|a| *a), "{asked:?}");
    // (Raft's own is ELECTION_TICKS later at least)
    let after = &asked[last..last + ELECTION_TICKS - 1];
    assert!(after.iter().all(|a| !a), "{asked:?}");
    let dead = s.core(l).me;
    assert!(s.core(rest[0]).first(dead) && !s.core(rest[1]).first(dead));
    let other = raft_id(rest[0], 7);
    s.core(rest[1]).disks.insert(rest[0], other);
    assert!(s.core(rest[1]).first(dead));
}

/// Why: Raft stops the process at an entry it is to apply that does not read, as it asks for
/// votes: a node alone would stop at every start, till a peer that has the entry is back.
#[test]
fn a_node_alone_with_an_entry_that_does_not_read_waits() {
    let mut s = Sim::new(2);
    s.fill = 100_000;
    for n in 0..N {
        s.core(n).cfg.segment.0 = 100_000;
    }
    let all: Vec<u32> = (0..N).collect();
    s.arrive(&all);
    (0..60).for_each(|_| s.beat(&all));
    let l = s.leads(&all).unwrap();
    // (past the segment the entry is in: a log whose end is damaged is refused)
    for _ in 0..400 {
        s.append(l);
        s.beat(&all);
    }
    let store = s.core(1).wal.store.clone();
    let is = |i: &u64| store.entry(*i).unwrap().is_some_and(|b| b.len() > 60);
    let at = (1..).find(is).unwrap();
    drop(store);
    rot(&s, 1, at);
    all.iter().for_each(|&n| s.stop(n));
    s.start(1);
    // (a round at a time: it always has the entry to do)
    let beats = |s: &mut Sim, of: &[u32]| {
        for _ in 0..200 {
            s.now += 10;
            for &n in of {
                let now = s.now;
                s.tick(n, now);
                s.round(n, false);
                for &m in of.iter().filter(|&&m| m != n) {
                    while !s.links[&(m, n)].is_empty() {
                        s.deliver(m, n);
                    }
                }
                s.round(n, false);
            }
        }
    };
    beats(&mut s, &[1]);
    assert!(s.core(1).applied < at);
    // (nor when it takes a leader for dead)
    let lead = s.core(1).members().voters.clone();
    let lead = lead.into_iter().find(|&id| node_of(id) == 0).unwrap();
    let r = &mut s.core(1).raft.as_mut().unwrap().raft;
    (r.leader_id, r.election_elapsed) = (lead, 0);
    // (nor when it is handed the lead, nor a candidate when a vote says that it is committed)
    let c = s.core(1);
    let mut m = Message {
        from: lead,
        to: c.me,
        term: c.term(),
        ..Message::default()
    };
    m.set_msg_type(MessageType::MsgTimeoutNow);
    let heard = |c: &mut Core<Req>, m: &Message| {
        c.heard(
            0,
            Peer::Raft(Box::new(m.clone()), 0, 0, Shows::default()),
            &mut Out::default(),
        )
        .unwrap();
    };
    heard(c, &m);
    let r = &mut c.raft.as_mut().unwrap().raft;
    let had = (r.raft_log.committed, r.term, r.vote);
    assert_eq!(r.state, StateRole::Follower);
    r.raft_log.committed = at - 1;
    r.become_candidate();
    m.set_msg_type(MessageType::MsgRequestVoteResponse);
    (m.term, m.reject, m.commit) = (r.term, true, at);
    m.commit_term = c.wal.store.term_of(at).unwrap();
    heard(c, &m);
    let r = &mut c.raft.as_mut().unwrap().raft;
    assert_eq!(r.raft_log.committed, at - 1);
    r.become_follower(had.1, lead);
    (r.raft_log.committed, r.vote) = (had.0, had.2);
    let now = s.now;
    s.core(1).tick(now);
    assert_eq!(s.core(1).leader(), Some(0)); // (which it hears)
    s.core(1).lost(0);
    assert_eq!(s.state(1).0, StateRole::Follower);
    s.start(0);
    beats(&mut s, &[0, 1]);
    assert!(s.core(1).applied > at);
}

/// Why: of two with the same log one asks and the other only votes, or each has its own vote and
/// neither leads; and the votes of a candidate may take a while, but not for ever.
#[test]
fn one_asks_and_a_candidate_asks_again_after_a_while() {
    let (mut s, l, rest) = Sim::led(2);
    let (a, b) = (rest[0], rest[1]);
    // (a leader is heard at each tick: its silence is counted in them)
    let all: Vec<u32> = (0..N).collect();
    for _ in 0..50 {
        s.beat(&all);
        assert!(s.state(a).1 <= 1 && s.state(b).1 <= 1);
    }
    let node = &mut s.nodes[l as usize];
    (node.core, node.out) = (None, Out::default());
    for n in [a, b] {
        s.core(n).lost(l);
        s.round(n, false);
    }
    assert_eq!(s.state(a).0, StateRole::PreCandidate);
    while !s.links[&(a, b)].is_empty() {
        s.deliver(a, b);
    }
    s.round(b, false);
    assert_eq!(s.state(b).0, StateRole::Follower);
    while !s.links[&(b, a)].is_empty() {
        s.deliver(b, a);
    }
    s.round(a, false);
    for _ in 1..2 * PATIENCE {
        assert_eq!(s.state(a).0, StateRole::Candidate);
        s.beat(&[a]);
    }
    assert_eq!(s.state(a).0, StateRole::Candidate);
    s.beat(&[a]);
    assert_eq!(s.state(a).0, StateRole::PreCandidate);
}

/// Why: Raft reads a proposal's change of members with protobuf 2, which nobody keeps up
/// (RUSTSEC-2024-0437), and no peer's bytes are to get there: in no kind of message, as no kind of
/// entry, to a leader or not. These are ones it takes (a member more, and a group it does not know) and
/// `change` does not: read by it anywhere, they would be in a leader's log, or a member more.
#[test]
fn no_message_of_a_peer_reaches_protobuf() {
    let more = Bytes::from_static(&[0x12, 4, 0x08, 0, 0x10, 5, 0x23, 0x24]);
    let (mut heard, mut refused, mut applied) = (0, 0, 0);
    for kind in 0..19 {
        for of in [
            EntryType::EntryNormal,
            EntryType::EntryConfChange,
            EntryType::EntryConfChangeV2,
        ] {
            let (mut s, l, rest) = Sim::led(3);
            for (from, to) in [(l, rest[0]), (rest[0], l)] {
                let (term, me) = (s.core(from).term(), s.core(from).me);
                let c = s.core(to);
                let last = c.last();
                let mut e = Entry {
                    index: last + 1,
                    term,
                    data: more.clone(),
                    ..Entry::default()
                };
                e.set_entry_type(of);
                let mut m = Message {
                    from: me,
                    to: c.me,
                    // (a question that a node passes on has none)
                    term: term * (kind != MessageType::MsgReadIndex as i32) as u64,
                    log_term: c.wal.store.term_of(last).unwrap(),
                    index: last,
                    // (none but this one brings the entry that it says is committed)
                    commit: last + (kind == MessageType::MsgAppend as i32) as u64,
                    entries: vec![e].into(),
                    ..Message::default()
                };
                m.set_msg_type(<MessageType as protobuf::ProtobufEnum>::from_i32(kind).unwrap());
                let b = Peer::Raft(Box::new(m), 0, 0, Shows::default())
                    .encode()
                    .concat();
                let Ok(p) = Peer::decode(&b.into()) else {
                    refused += 1;
                    continue;
                };
                heard += 1;
                let mut out = Out::default();
                let _ = c.heard(from, p, &mut out);
                let took = c.raft.as_ref().unwrap().raft.raft_log.last_index() > last;
                assert_eq!(took, kind == MessageType::MsgAppend as i32 && to != l);
                let (members, mut end) = (c.members(), Ok(()));
                for i in 0..5 {
                    end = end.and_then(|()| match c.begin(i, &mut out)? {
                        true => c.sync(&mut out),
                        false => Ok(()),
                    });
                }
                assert_eq!(c.members(), members);
                if took && of != EntryType::EntryNormal {
                    let e = end.unwrap_err().to_string();
                    assert_eq!(e, "not a change of members");
                    applied += 1;
                }
            }
        }
    }
    // (what is no peer's to say: a proposal and what else a node says to itself)
    assert_eq!((heard, refused, applied), (12 * 6, 7 * 6, 2));
}

/// Why: Raft's library panics at numbers that no node of ours says, and a panic ends the node. Whoever
/// has the peers' token can say any. (That none is refused which a node does say is every other test's
/// here: `deliver` unwraps.)
#[test]
fn no_numbers_of_a_peer_s_end_a_node() {
    let mut rng = StdRng::seed_from_u64(7);
    for cell in 0..40 {
        let (mut s, l, rest) = Sim::led(3);
        (0..cell % 7).for_each(|_| turn(&mut s));
        for (from, to) in [(l, rest[0]), (rest[0], l), (rest[0], rest[1])] {
            if [from, to]
                .iter()
                .any(|&n| s.nodes[n as usize].core.is_none())
            {
                continue;
            }
            let me = s.core(from).me;
            let c = s.core(to);
            let mut seldom = [0; 40];
            (seldom[0], seldom[1]) = (1, u64::MAX);
            for _ in 0..400 {
                let (last, had) = (c.last(), c.raft.as_ref().unwrap().raft.raft_log.committed);
                let at = [
                    0,
                    1,
                    had.saturating_sub(1),
                    had,
                    last,
                    last + 1,
                    last + 5,
                    u64::MAX - 1,
                    u64::MAX,
                ];
                let now = c.term();
                // (half of them leave the term as it is: a leader stays one)
                let more = [now, now + 1, u64::MAX - 1, u64::MAX].map(|t| match cell % 2 {
                    0 => t,
                    _ => now,
                });
                let terms = [&[0, 1, now - 1, now, now][..], &more].concat();
                let mut any = |of: &[u64]| of[rng.random_range(0..of.len())];
                let mut m = Message {
                    from: me,
                    to: c.me,
                    term: any(&terms),
                    log_term: any(&terms),
                    index: any(&at),
                    commit: any(&at),
                    commit_term: any(&terms),
                    reject: any(&[0, 1]) == 1,
                    reject_hint: any(&at),
                    request_snapshot: any(&seldom),
                    ..Message::default()
                };
                // (half the time as it should be, or few get past the first look)
                if any(&[0, 1]) == 1
                    && let Ok(t) = c.wal.store.term_of(m.index).ok_or(())
                {
                    m.log_term = t;
                }
                let follows = any(&[0, 1, 1]) == 1;
                m.entries = (0..any(&[0, 1, 1, 3]))
                    .map(|i| Entry {
                        index: match follows {
                            true => m.index.wrapping_add(i + 1),
                            false => any(&at),
                        },
                        term: any(&terms),
                        ..Entry::default()
                    })
                    .collect::<Vec<_>>()
                    .into();
                let kind = rng.random_range(0..19);
                m.set_msg_type(<MessageType as protobuf::ProtobufEnum>::from_i32(kind).unwrap());
                let b = Peer::Raft(Box::new(m), 0, 0, Shows::default())
                    .encode()
                    .concat();
                let Ok(p) = Peer::decode(&b.into()) else {
                    continue;
                };
                let mut out = Out::default();
                let _ = c.heard(from, p, &mut out);
                // (an empty entry is what a new leader begins with: these are taken)
                // (many are heard between two writes)
                if rng.random() && c.begin(1, &mut out).unwrap() {
                    c.sync(&mut out).unwrap();
                }
            }
        }
    }
}

/// Why: a term is kept on the disk and only grows. One that a peer said close to the last that is
/// taken would leave no room for the elections after it, for good.
#[test]
fn a_term_that_a_peer_says_leaves_room_for_others() {
    let (mut s, l, rest) = Sim::led(3);
    let (term, me) = (s.core(l).term(), s.core(l).me);
    let c = s.core(rest[0]);
    let mut beat = |term| {
        let mut m = Message {
            from: me,
            to: c.me,
            term,
            ..Message::default()
        };
        m.set_msg_type(MessageType::MsgHeartbeat);
        c.heard(
            l,
            Peer::Raft(Box::new(m), 0, 0, Shows::default()),
            &mut Out::default(),
        )
    };
    for far in [term + TERMS + 1, u64::MAX / 2 - 1, u64::MAX] {
        assert!(beat(far).is_err(), "{far}");
    }
    beat(term + TERMS / 2).unwrap();
    // (nor one in an offer of a copy that is ahead of the log, which goes no further than to ask for it)
    let mut offer = Message {
        from: me,
        to: c.me,
        term: c.term() + TERMS + 1,
        ..Message::default()
    };
    offer.set_msg_type(MessageType::MsgSnapshot);
    let at = offer.mut_snapshot().mut_metadata();
    (at.index, at.term) = (c.last() + 100, c.term() + TERMS + 1);
    // (the first is answered with where the log is; the same offer again is taken)
    for _ in 0..2 {
        let mut out = Out::default();
        let offer = Peer::Raft(Box::new(offer.clone()), 0, 0, Shows::default());
        assert!(c.heard(l, offer, &mut out).is_err());
        assert_eq!(out.copy, None);
    }
    let all: Vec<u32> = (0..N).collect();
    (0..200).for_each(|_| s.beat(&all));
    let l = s.leads(&all).unwrap();
    assert!(s.core(l).term() > term + TERMS / 2);
}

/// Why: a node that started takes the term that the others say they are in. One close to the last there is was
/// on its disk for good, and the next question to the others past it ended the node, at each start.
#[test]
fn a_term_that_a_peer_says_it_is_in_leaves_room_too() {
    let (mut s, l, rest) = Sim::led(3);
    let (n, said) = (rest[0], s.core(l).say());
    s.stop(n);
    s.start(n);
    let c = s.core(n);
    let was = c.term();
    for far in [was + TERMS + 1, u64::MAX] {
        let said = Said {
            term: far,
            ..said.clone()
        };
        assert!(c.heard(l, Peer::Said(said), &mut Out::default()).is_err());
        assert_eq!(c.term(), was);
    }
    // (as far as that is taken)
    let edge = Said {
        term: was + TERMS,
        ..said.clone()
    };
    c.heard(l, Peer::Said(edge), &mut Out::default()).unwrap();
    c.heard(l, Peer::Said(said), &mut Out::default()).unwrap();
}

/// Why: a blank node has no term of its own. Held to how far others may be ahead of it, it would have refused
/// each node of a cell that is long past that, and no lost disk of theirs could be replaced.
#[test]
fn a_blank_node_joins_a_cell_of_whatever_term() {
    let (mut s, l, _) = Sim::led(3);
    let said = Said {
        term: 3 * TERMS,
        ..s.core(l).say()
    };
    let mut cfg = s.cfg((l + 1) % N);
    cfg.dir = s.dir.path().join("blank");
    cfg.log.dir = cfg.dir.join(LOG);
    let mut c = Core::<Req>::open(cfg, 9).unwrap();
    let mut out = Out::default();
    c.heard(l, Peer::Said(said), &mut out).unwrap();
    assert_eq!(out.copy, Some(l));
    // (nor is such a term taken, once it is in one)
    c.form(vec![c.me]).unwrap();
    c.unheard.insert(l);
    c.learn();
    assert_eq!((c.term(), c.unheard.contains(&l)), (0, true));
}

/// Why: what a cell's one voter is told to lead with is on its disk too, and it needs no vote for it.
#[test]
fn one_that_votes_alone_leads_with_what_is_written() {
    let (mut s, l, _) = Sim::led(3);
    let me = s.core(l).me;
    (0..N).for_each(|n| s.stop(n));
    form_alone(&s.cfg(0), 7, 0).unwrap();
    let mut c = Core::<Req>::open(s.cfg(0), 9).unwrap();
    // (the others say no more than what is known of them)
    c.unheard.clear();
    c.floors.clear();
    while c.applied < c.last() || c.members().voters != [c.me] {
        let mut out = Out::default();
        assert!(c.begin(1, &mut out).unwrap(), "{:?}", c.members());
        c.sync(&mut out).unwrap();
    }
    let (last, term) = (c.last(), c.term() + 1);
    let mut say = |kind, entries: Vec<Entry>| {
        let mut m = Message {
            from: raft_id(1, (me >> 32) as u32),
            to: c.me,
            term,
            log_term: c.wal.store.term_of(last).unwrap(),
            index: last,
            entries: entries.into(),
            ..Message::default()
        };
        m.set_msg_type(kind);
        c.heard(
            1,
            Peer::Raft(Box::new(m), 0, 0, Shows::default()),
            &mut Out::default(),
        )
        .unwrap();
        let r = &c.raft.as_ref().unwrap().raft;
        (r.raft_log.last_index(), c.leads())
    };
    let e = Entry {
        index: last + 1,
        term,
        ..Entry::default()
    };
    assert_eq!(say(MessageType::MsgAppend, vec![e]), (last + 1, false));
    assert!(!say(MessageType::MsgTimeoutNow, vec![]).1);
    let mut out = Out::default();
    assert!(c.begin(1, &mut out).unwrap());
    c.sync(&mut out).unwrap();
    let mut m = Message {
        from: raft_id(1, (me >> 32) as u32),
        to: c.me,
        term,
        ..Message::default()
    };
    m.set_msg_type(MessageType::MsgTimeoutNow);
    c.heard(
        1,
        Peer::Raft(Box::new(m), 0, 0, Shows::default()),
        &mut Out::default(),
    )
    .unwrap();
    assert!(c.leads());
}

/// Why: a leader with nothing on its disk yet has no copy to give, and Raft's library ends it at one that
/// is asked for. No node of ours asks so: a copy is offered (`Out::copy`).
#[test]
fn a_copy_is_not_asked_for_in_an_answer() {
    let (mut s, l, rest) = Sim::led(3);
    let (from, c) = (s.core(rest[0]).me, s.core(l));
    let mut m = Message {
        from,
        to: c.me,
        term: c.term(),
        reject: true,
        ..Message::default()
    };
    m.set_msg_type(MessageType::MsgAppendResponse);
    m.request_snapshot = 1;
    let mut say = |m: &Message| {
        c.heard(
            rest[0],
            Peer::Raft(Box::new(m.clone()), 0, 0, Shows::default()),
            &mut Out::default(),
        )
    };
    assert!(say(&m).is_err());
    m.request_snapshot = 0;
    say(&m).unwrap();
}

/// Why: a node hears many messages before it writes. One that was sent entries, the lead and a vote
/// between two writes led with a log that was not on its disk, and Raft's library ends the node at that.
#[test]
fn no_node_leads_before_its_log_is_written() {
    let (mut s, l, rest) = Sim::led(3);
    let (term, me) = (s.core(l).term(), s.core(l).me);
    let c = s.core(rest[0]);
    let last = c.last();
    let mut out = Out::default();
    let mut say = |c: &mut Core<Req>, kind, term, entries: Vec<Entry>| {
        let mut m = Message {
            from: me,
            to: c.me,
            term,
            log_term: c.wal.store.term_of(last).unwrap(),
            index: last,
            entries: entries.into(),
            ..Message::default()
        };
        m.set_msg_type(kind);
        let p = Peer::Raft(Box::new(m), 0, 0, Shows::default());
        c.heard(l, p, &mut out).unwrap();
    };
    let e = Entry {
        index: last + 1,
        term,
        ..Entry::default()
    };
    let state = |c: &Core<Req>| c.raft.as_ref().unwrap().raft.state;
    say(c, MessageType::MsgAppend, term, vec![e]);
    say(c, MessageType::MsgTimeoutNow, term, vec![]);
    assert_eq!(state(c), StateRole::Follower);
    // (once it is written it asks, and the vote counts)
    let mut to = Out::default();
    assert!(c.begin(1, &mut to).unwrap());
    c.sync(&mut to).unwrap();
    say(c, MessageType::MsgTimeoutNow, term, vec![]);
    assert_eq!(state(c), StateRole::Candidate);
    say(c, MessageType::MsgRequestVoteResponse, term + 1, vec![]);
    assert_eq!(state(c), StateRole::Leader);
}

/// Why: a node asks its core before its cell is formed too, and hears peers then.
#[test]
fn a_core_without_a_cell_answers() {
    let mut s = Sim::new(4);
    (0..100).for_each(|_| turn(&mut s));
    let mut cfg = s.cfg(0);
    cfg.dir = s.dir.path().join("blank");
    cfg.log.dir = cfg.dir.join(LOG);
    let mut c = Core::<Req>::open(cfg.clone(), 9).unwrap();
    assert!(c.copies(1).is_empty() && !c.hand_over());
    c.has(Some(0), u64::MAX, 0);
    assert!(!c.yields());
    let m = Peer::Raft(Box::default(), 0, 0, Shows::default());
    c.heard(1, m, &mut Out::default()).unwrap();
    // its `cell.json` cannot be put in place: the storage's failure, which ends the node
    std::fs::create_dir(cfg.dir.join("cell.tmp")).unwrap();
    let e = c.form(vec![c.me]).unwrap_err();
    assert!(e.is::<leader0_storage::Error>(), "{e:#}");
    drop(c);
    std::fs::remove_dir(cfg.dir.join("cell.tmp")).unwrap();
    // the one disk left may be a blank one (two members go, and what is lost is said)
    assert_eq!(form_alone(&cfg, 7, 0).unwrap(), 3);
    assert!(Core::<Req>::open(cfg, 9).unwrap().formed());
    // a message that is a node's own business is no peer's
    let mut m = Message::default();
    m.set_msg_type(MessageType::MsgHup);
    (m.from, m.to) = (s.core(0).me, s.core(1).me);
    let e = s.core(1).heard(
        0,
        Peer::Raft(Box::new(m), 0, 0, Shows::default()),
        &mut Out::default(),
    );
    assert!(e.is_err());
}

/// Why: what is there and does not open is no blank disk: taken for one, the node would forget its
/// votes.
#[test]
fn a_directory_that_does_not_open_is_refused() {
    let s = Sim::new(2);
    for bad in ["cell.json", "log/MANIFEST"] {
        let mut cfg = s.cfg(0);
        cfg.dir = s.dir.path().join(bad.replace('/', "-"));
        cfg.log.dir = cfg.dir.join(LOG);
        std::fs::create_dir_all(cfg.dir.join(bad)).unwrap();
        assert!(Core::<Req>::open(cfg, 9).is_err(), "{bad}");
    }
}

/// Why: an entry that was asked for from a peer may be one that retention took meanwhile: a read
/// that began before still wants it, and the log must not have it again.
#[test]
fn an_entry_that_comes_after_it_went_is_for_readers_alone() {
    let (mut s, l) = aged();
    let c = s.core(l);
    let e = c.wal.store.whole(1).unwrap().unwrap();
    let to = c.wal.after(3).unwrap();
    c.wal.drop_to(to).unwrap();
    assert!(c.wal.store.entry(1).unwrap().is_none());
    c.asked.insert(1, Default::default());
    c.heard((l + 1) % N, Peer::Have(e), &mut Out::default())
        .unwrap();
    assert!(c.segs.mends(1, "any") && c.wal.store.entry(1).unwrap().is_none());
}

/// Why: the disk an operator goes on from may be one that was being replaced, in the middle of it:
/// it counted for the old half of the change alone, and is to be the cell's one member all the same.
#[test]
fn a_cell_goes_on_from_a_disk_that_was_being_replaced() {
    let s = Sim::new(4);
    let mut cfg = s.cfg(0);
    cfg.dir = s.dir.path().join("one");
    cfg.log.dir = cfg.dir.join(LOG);
    let mut c = Core::<Req>::open(cfg.clone(), 9).unwrap();
    let (me, others) = (c.me, [raft_id(1, 5), raft_id(2, 5)]);
    c.form(vec![me, others[0], others[1]]).unwrap();
    let mut cc = ConfChangeV2::default();
    let of = |t, id| {
        let mut c = ConfChangeSingle::default();
        c.set_change_type(t);
        c.node_id = id;
        c
    };
    let new = of(ConfChangeType::AddNode, raft_id(0, 77));
    cc.set_changes(vec![new, of(ConfChangeType::RemoveNode, me)].into());
    let e = Entry {
        index: 1,
        term: 1,
        entry_type: EntryType::EntryConfChangeV2,
        data: cc.write_to_bytes().unwrap().into(),
        ..Entry::default()
    };
    c.wal.write(&[e], None, 0, true).unwrap();
    drop(c);
    form_alone(&cfg, 7, 0).unwrap();
    let mut c = Core::<Req>::open(cfg, 9).unwrap();
    // (it waits for the others' word first: its disk may be a copy of before they joined it)
    for i in 0..ALONE as u64 + 200 {
        c.tick(i);
        while c.begin(i, &mut Out::default()).unwrap() {
            c.sync(&mut Out::default()).unwrap();
        }
    }
    assert_eq!(c.members().voters, [me]);
    assert!(c.leads());
}

impl<R> Core<R> {
    /// As if `node` led the cell.
    pub fn follows(&mut self, node: u32) {
        let r = &mut self.raft.as_mut().expect("a cell").raft;
        (r.state, r.leader_id) = (StateRole::Follower, node as u64);
    }
}

/// Why: Raft takes nothing while the lead is handed over, and a hand-over may come to nothing. What
/// other nodes gave the leader meanwhile is then asked of the same leader in the same term, and
/// waits for no answer that is still to come.
#[test]
fn what_a_peer_gave_a_leader_whose_hand_over_failed_goes_in() {
    let (mut s, l) = aged();
    let [a, b] = [(l + 1) % N, (l + 2) % N];
    let to = s.core(b).me;
    s.core(l).raft.as_mut().unwrap().transfer_leader(to);
    let before = s.core(a).waits().0;
    s.append(a);
    assert_eq!(s.core(a).waits().0, before + 1);
    let term = s.core(l).term();
    // (the one that was to lead hangs)
    for _ in 0..200 {
        turn_of(&mut s, l);
        turn_of(&mut s, a);
    }
    let c = s.core(l);
    assert!(c.leads() && c.term() == term);
    assert_eq!(c.raft.as_ref().unwrap().raft.lead_transferee, None);
    assert_eq!(s.core(a).waits().0, 0);
}

/// Why: the others go by what a node last said of its room. One that hears late that there is none for a
/// client's write, or none but for the drop, goes on taking what this disk has no room for.
#[test]
fn a_disk_that_crosses_a_bound_of_its_room_is_news() {
    let (mut s, l) = aged();
    let c = s.core(l);
    let mut said = c.say();
    let small = c.small() as i64;
    let bounds = [-small - 1, -small, -small + 1, 0, 1];
    let told = bounds.map(|spare| {
        said.spare = spare;
        c.news(&said)[..2].to_vec()
    });
    let (none, few, room) = ([false, false], [false, true], [true, true]);
    assert_eq!(told, [none, none, few, few, room]);
}

/// Why: a leader that is cut off takes writes as long as it thinks that it leads, and none is stored.
#[test]
fn a_leader_cut_off_knows_of_none_within_two_elections() {
    let (mut s, l, _) = Sim::led(3);
    for _ in 0..2 * ELECTION_TICKS {
        turn_of(&mut s, l);
    }
    assert_eq!(s.core(l).leader(), None);
}

/// Why: a delete is given to a leader once. One that is on its way as something else is given up is still to be
/// answered by its entry: told that nobody knows, its asker looks for what became of it for nothing.
#[test]
fn what_is_given_up_under_a_leader_leaves_the_rest_as_it_was() {
    let (mut s, l, rest) = Sim::led(3);
    let n = rest[0];
    let now = s.clock(n);
    let c = s.core(n);
    assert_eq!(c.leader(), Some(l));
    c.submit(Kind::Delete, vec![], "s".into(), Req::Delete, now);
    let mut out = Out::default();
    c.begin(now, &mut out).unwrap();
    c.submit(Kind::Append, vec![], "x".into(), Req::Delete, now - 1);
    let given = c.given;
    assert_eq!(c.expire(0, now).len(), 1);
    assert_eq!((c.given, c.waits().0), (given, 1));
    // (its leader gives up one of its own, and still has what the node sent it, which nobody sends again)
    let (_, ops) = out.send.pop().unwrap();
    let now = s.clock(l);
    let c = s.core(l);
    c.mono = now;
    let mut out = Out::default();
    c.heard(n, ops, &mut out).unwrap();
    let queued = c.waits().1;
    assert!(queued > 0);
    c.submit(Kind::Append, vec![], "y".into(), Req::Delete, now - 1);
    assert_eq!(c.expire(0, now).len(), 1);
    assert_eq!(c.waits(), (0, queued));
}

/// Why: who asked was told that nobody knows whether it is done, and may have asked another node since. A
/// delete carried out after that takes what was written in between, and what nobody waits for any more
/// would fill the memory of a node that is cut off.
#[test]
fn what_is_waited_for_no_more_is_given_to_no_leader_that_returns() {
    let (mut s, l, rest) = Sim::led(3);
    let n = rest[0];
    let term = s.core(n).term();
    // (it hears nothing, on a link that stays)
    let mut now = s.now;
    while s.core(n).leader().is_some() {
        now += 2;
        s.core(n).tick(now);
    }
    for (kind, body) in [(Kind::Delete, "s"), (Kind::Command, "x")] {
        let c = s.core(n);
        c.submit(kind, vec![], body.into(), Req::Delete, 100);
        assert!(c.waits().1 > 0);
        assert_eq!(c.expire(101, 101).len(), 1);
        assert_eq!(c.waits(), (0, 0));
        assert!(c.own.is_empty());
    }
    let (deletes, last) = (s.deletes.len(), s.core(n).applied);
    for _ in 0..40 {
        turn(&mut s);
    }
    assert_eq!((s.core(n).leader(), s.core(n).term()), (Some(l), term));
    assert_eq!((s.deletes.len(), s.core(n).applied), (deletes, last));
}

/// Why: what a node gave to the leader before it was cut off is on its link still, which outlives a cut of
/// up to 3 s. The leader leads on, and takes it as the cut is over: a delete whose asker was told that
/// nobody knows, and who wrote again since.
#[test]
fn what_is_waited_for_no_more_is_not_taken_from_a_link_that_was_held_up() {
    let (mut s, l, rest) = Sim::led(3);
    let (n, other) = (rest[0], rest[1]);
    let (now, by) = (s.now, Bytes::from(7u64.to_le_bytes().to_vec()));
    let asked = s.clock(n);
    s.core(n)
        .submit(Kind::Delete, vec![], by, Req::Delete, asked);
    s.round(n, false);
    // (nothing reaches it, nor what it sent the others: they go on)
    let mut at = now;
    while s.core(n).leader().is_some() || at < now + 300 {
        at += 2;
        s.core(n).tick(at);
        if at.is_multiple_of(10) {
            s.beat(&[l, other]);
        }
    }
    assert_eq!(s.core(n).expire(asked + at - now, 0).len(), 1);
    let newest = s.newest_ack;
    s.append(l);
    (0..5).for_each(|_| s.beat(&[l, other]));
    assert!(s.newest_ack > newest);
    assert!(s.core(l).leads());
    let written = s.core(l).applied;
    (0..20).for_each(|_| s.beat(&[l, other, n]));
    let late = s.deletes.get(&7).filter(|&&at| at > written);
    assert_eq!(late, None, "it takes what was written up to {written}");
}

/// Why: a leader that took what was given up would do the harm above, and one that refused what is still
/// waited for would have no delete done that a client sends to another node. Whatever the nodes' clocks
/// say, and however long the leader's word and the op were on their way.
#[test]
fn a_leader_takes_a_delete_from_a_peer_as_long_as_it_is_waited_for() {
    let mut took = [0, 0];
    for i in 0..300 {
        // (every second one's clocks are far apart)
        let (mut s, l, rest) = Sim::led(if i % 2 == 0 { 3 } else { 4 });
        let n = rest[0];
        let waits = s.core(n).cfg.waits_ms;
        // (the leader's last word is so old as it is heard; the op was asked for so long before it is
        // given, and is so long on its way)
        let mut rng = StdRng::seed_from_u64(i);
        let [word, held, way] = [100, 100, 400].map(|most| rng.random_range(0..most));
        let said = {
            let clock = s.clock(l);
            let c = s.core(l);
            c.mono = clock;
            c.say()
        };
        s.now += word;
        let (clock, asked) = (s.clock(n), s.clock(n) - held);
        let c = s.core(n);
        c.mono = clock;
        let mut out = Out::default();
        c.heard(l, Peer::Said(said), &mut out).unwrap();
        let by = Bytes::from(7u64.to_le_bytes().to_vec());
        c.submit(Kind::Delete, vec![], by, Req::Delete, asked);
        c.begin(clock, &mut out).unwrap();
        let ops = out
            .send
            .into_iter()
            .find(|(_, p)| matches!(p, Peer::Ops(..)));
        s.now += way;
        let clock = s.clock(l);
        let c = s.core(l);
        c.mono = clock;
        c.heard(n, ops.unwrap().1, &mut Out::default()).unwrap();
        let taken = c.waits().1 > 0;
        took[taken as usize] += 1;
        assert!(!taken || held + way < waits, "{word} {held} {way}");
        assert!(
            taken || word + held + way >= waits - waits / 8,
            "{word} {held} {way}"
        );
    }
    assert!(took.iter().all(|&n| n > 50), "{took:?}");
}

/// Why: a leader takes a delete from a peer up to when that gives it up. One that is answered sooner, as
/// another leads, has its asker write again while it is still on its way.
#[test]
fn a_delete_that_was_given_is_answered_by_its_entry_or_as_its_time_is_over() {
    let (mut s, l, rest) = Sim::led(3);
    let (n, other) = (rest[0], rest[1]);
    let (at, by) = (s.clock(n), Bytes::from(7u64.to_le_bytes().to_vec()));
    s.core(n).submit(Kind::Delete, vec![], by, Req::Delete, at);
    s.round(n, false);
    // (it is lost with the leader)
    s.cut(n, l);
    s.stop(l);
    while s.core(n).leader().is_none_or(|to| to == l) {
        s.beat(&[n, other]);
    }
    (0..5).for_each(|_| s.beat(&[n, other]));
    assert_eq!(s.core(n).waits().0, 1);
    let waits = s.core(n).cfg.waits_ms;
    assert!(s.clock(n) < at + waits, "{}", s.clock(n) - at);
    assert_eq!(s.core(n).expire(at + 1, 0).len(), 1);
    assert!(s.deletes.is_empty());
}

/// Why: what a node says to its leader waits behind what it gave it to write. Given all that clients have in
/// flight, each new leader heard no majority in time, and was the next to go (rule `window` of `CellFailover`).
/// And a leader that writes all of its own at once has its followers' clients wait behind it.
#[test]
fn a_node_has_only_so_much_with_its_leader_that_it_has_not_seen_applied() {
    const MOST: usize = 16 << 10;
    for leads in [true, false] {
        let (mut s, l, rest) = Sim::led(3);
        let n = if leads { l } else { rest[0] };
        let now = s.clock(n);
        (0..2000).for_each(|_| s.append(n));
        let bytes = |c: &Core<Req>| c.waiting.values().map(|w| w.body.len()).sum::<usize>();
        let (all, waits) = (bytes(s.core(n)), s.core(n).waits().0);
        assert!(all > 3 * MOST, "{all}");
        let gives = |c: &mut Core<Req>| {
            let end = |c: &Core<Req>| c.raft.as_ref().unwrap().raft.raft_log.last_index();
            let (was, mut out) = (end(c), Out::default());
            c.give(now, &mut out);
            let log = &c.raft.as_ref().unwrap().raft.raft_log;
            let of = log.entries(was + 1, None, raft::GetEntriesContext::empty(false));
            let logged = of
                .unwrap_or_default()
                .iter()
                .map(|e| e.data.len())
                .sum::<usize>();
            let sent = out.send.iter().map(|(_, p)| match p {
                Peer::Ops(_, _, b) => b.len(),
                _ => 0,
            });
            logged + sent.sum::<usize>()
        };
        // (over as many rounds as it takes)
        let mut given = 0;
        while let more @ 1.. = gives(s.core(n)) {
            given += more;
        }
        // (the last op may pass it)
        assert!(
            given > MOST / 2 && given < 2 * MOST,
            "{leads}: {given} of {all}"
        );
        // (nor is there work till some of it is applied)
        assert_eq!(gives(s.core(n)), 0);
        assert_eq!(s.core(n).waits().0, waits);
    }
}

/// Why: a leader short of room lets go of what it was to write. Counted as with it still, that would keep
/// the next writes out till its askers give up, though there is room again.
#[test]
fn what_a_leader_lets_go_of_is_with_it_no_more() {
    // (the cell's disks are short; or its own is, as it looked at it again)
    for looks in [false, true] {
        let (mut s, l, _) = Sim::led(3);
        let now = s.clock(l);
        (0..2000).for_each(|_| s.append(l));
        let c = s.core(l);
        let had = (c.spare, c.left, c.told);
        match looks {
            true => (c.left, c.told) = (0, 0),
            false => c.spare = i64::MIN / 2,
        }
        let last = |c: &Core<Req>| c.raft.as_ref().unwrap().raft.raft_log.last_index();
        let was = last(c);
        while c.due() {
            c.give(now, &mut Out::default());
        }
        assert!(c.own.is_empty() && c.queue.is_empty(), "{looks}");
        assert_eq!((c.with, last(c)), (0, was), "{looks}");
        (c.spare, c.left, c.told) = had;
        s.append(l);
        assert!(s.core(l).due());
    }
}

/// Why: a peer that has yet to say what it has may have the room that is missing: let go of before it says,
/// a write that the cell could take a moment later has no known outcome.
#[test]
fn a_leader_holds_what_a_peer_that_has_yet_to_say_may_have_room_for() {
    for unknown in [true, false] {
        let (mut s, l, rest) = Sim::led(3);
        let now = s.clock(l);
        let c = s.core(l);
        c.submit(Kind::Append, b"head".into(), "x".into(), Req::Delete, now);
        rest.iter()
            .for_each(|n| c.peers.get_mut(n).unwrap().spare = i64::MIN / 2);
        if unknown {
            let p = c.peers.get_mut(&rest[1]).unwrap();
            (p.spare, p.floor) = (1 << 40, true);
        }
        c.give(now, &mut Out::default());
        // (and all of it is counted, its head too)
        let with = if unknown { op::OP_HEAD as u64 + 5 } else { 0 };
        assert_eq!(
            (c.held, c.queue.len(), c.with),
            (unknown, unknown as usize, with)
        );
    }
}

/// Why: what a node has yet to give goes as what it gave is applied, to whoever leads by then; and all of it.
#[test]
fn what_a_node_has_yet_to_give_goes_as_the_rest_is_applied() {
    for lost in [false, true] {
        let (mut s, l, rest) = Sim::led(3);
        let n = rest[0];
        (0..2000).for_each(|_| s.append(n));
        s.round(n, false);
        let of = match lost {
            true => {
                s.stop(l);
                rest
            }
            false => vec![0, 1, 2],
        };
        (0..60).for_each(|_| s.beat(&of));
        assert_eq!(s.core(n).waits(), (0, 0), "{lost}");
    }
}

/// Why: what is to be given again may be applied first, from the log it was given to before: a leader that
/// hands the lead over gives nothing meanwhile. It goes no second time, and takes no room of the rest.
#[test]
fn what_was_applied_before_it_went_again_is_not_given() {
    let (mut s, l, rest) = Sim::led(3);
    let now = s.clock(l);
    s.append(l);
    let c = s.core(l);
    c.give(now, &mut Out::default());
    let last = |c: &Core<Req>| c.raft.as_ref().unwrap().raft.raft_log.last_index();
    let was = last(c);
    let to = c.peers[&rest[0]].id;
    c.given = (0, 0);
    c.raft.as_mut().unwrap().raft.lead_transferee = Some(to);
    c.give(now, &mut Out::default());
    assert_eq!((c.own.len(), last(c)), (1, was));
    c.raft.as_mut().unwrap().raft.lead_transferee = None;
    // (the hand-over takes as long as the entry does)
    let own = std::mem::take(&mut c.own);
    while s.core(l).applied < was {
        s.beat(&[0, 1, 2]);
    }
    let c = s.core(l);
    c.own = own;
    assert_eq!((c.waits(), c.own.len()), ((0, 0), 1));
    let was = last(c);
    c.give(now, &mut Out::default());
    assert_eq!((c.own.len(), c.with, last(c)), (0, 0, was));
}

/// Why: a leader holds what it takes till a majority has room, longer than who asked waits. It is told that
/// nobody knows, and a delete that is done once there is room is one that it did not see coming.
#[test]
fn a_leader_that_held_a_delete_past_its_time_does_it_no_more() {
    for (of_a_peer, late) in [(false, false), (false, true), (true, false), (true, true)] {
        let (mut s, l, rest) = Sim::led(3);
        // (it does not know yet what room the others have)
        let peers = std::mem::take(&mut s.core(l).peers);
        let n = if of_a_peer { rest[0] } else { l };
        let (at, by) = (s.clock(n), Bytes::from(7u64.to_le_bytes().to_vec()));
        s.core(n).submit(Kind::Delete, vec![], by, Req::Delete, at);
        s.round(n, false);
        s.arrive(&[n, l]);
        s.append(l);
        s.round(l, false);
        let (last, waits) = (s.core(l).last(), s.core(l).cfg.waits_ms);
        assert_eq!(s.core(l).queue.len(), 1);
        if late {
            s.now += waits;
            assert_eq!(s.core(n).expire(at + 1, 0).len(), 1);
        }
        s.core(l).peers = peers;
        (0..5).for_each(|_| s.beat(&[0, 1, 2]));
        let c = s.core(l);
        let of = |i| c.wal.store.whole(i).unwrap().unwrap().data;
        let kinds: Vec<Kind> = (last + 1..=c.applied)
            .flat_map(|i| op::ops(&of(i), op::GROUP_HEAD).unwrap())
            .map(|o| o.kind)
            .filter(|k| matches!(k, Kind::Delete | Kind::Append))
            .collect();
        // (what came with it is written with it; held as long, it is as late, and is not either: its
        // client is told so at its time, CellLate)
        let want: &[Kind] = if late {
            &[]
        } else {
            &[Kind::Delete, Kind::Append]
        };
        assert_eq!(kinds, want, "{of_a_peer} {late}");
    }
}

/// Why: a node keeps what it is asked for while its link to the leader is down, and sends it once there is
/// one. By then who asked for a delete may have been told that nobody knows.
#[test]
fn a_delete_that_waited_for_a_link_past_its_time_is_not_done() {
    for late in [false, true] {
        let (mut s, l, rest) = Sim::led(3);
        let n = rest[0];
        let link = s.core(n).peers.remove(&l).unwrap();
        let (at, by) = (s.clock(n), Bytes::from(7u64.to_le_bytes().to_vec()));
        s.core(n).submit(Kind::Delete, vec![], by, Req::Delete, at);
        s.round(n, false);
        assert!(s.core(n).leader() == Some(l) && s.core(n).own.len() == 1);
        if late {
            s.now += s.core(n).cfg.waits_ms;
            assert_eq!(s.core(n).expire(at + 1, 0).len(), 1);
        }
        s.core(n).peers.insert(l, link);
        (0..5).for_each(|_| s.beat(&[0, 1, 2]));
        assert_eq!(s.deletes.contains_key(&7), !late);
    }
}

/// Why: a client's delete is on its way to a leader that is cut off. The one that leads meanwhile stores what the
/// client writes behind it, and says so. The first then leads again, and reads the delete that waited there: it
/// would take the write. (Rule `term` of `CellGiven`)
#[test]
fn a_delete_sent_to_a_leader_of_before_takes_no_write_stored_since() {
    for seed in 0..6 {
        let (mut s, l, rest) = Sim::led(seed);
        let (n, next, now) = (rest[1], rest[0], s.clock(rest[1]));
        let delete = [&7u64.to_le_bytes()[..], b"t"].concat();
        s.core(n)
            .submit(Kind::Delete, vec![], delete.into(), Req::Delete, now);
        s.round(n, false);
        let mut turns = 0..500;
        let mut beat = |s: &mut Sim, of: &[u32]| {
            turns.next().expect("a leader, and what it is given");
            s.beat(of);
        };
        while s.core(n).leader() != Some(next) {
            beat(&mut s, &[n, next]);
        }
        s.offer(n, "t".into(), "w".into(), 0);
        let there = |c: &mut Core<Req>| c.table.get("t").is_some_and(|t| !t.logs.is_empty());
        while !there(s.core(n)) {
            beat(&mut s, &[n, next]);
        }
        let to = s.core(l).me;
        while s.core(l).leads() || s.core(l).applied < s.core(next).applied {
            beat(&mut s, &[l, next]);
        }
        s.core(next).raft.as_mut().unwrap().transfer_leader(to);
        while !s.core(l).leads() {
            beat(&mut s, &[l, next]);
        }
        let by = s.core(n).cfg.waits_ms;
        assert!(s.clock(n) < now + by / 2, "the delete is late anyway");
        (0..20).for_each(|_| s.beat(&[0, 1, 2]));
        for n in 0..N {
            assert!(there(s.core(n)), "seed {seed}, node {n}");
        }
        // (nobody knows of it, till its time is over)
        assert_eq!(s.core(n).waits().0, 1);
    }
}

/// Why: a group goes by the first of its deletes, commands and appends that is given up, or that one is done
/// late; and they all go with it: who asked for each is told then that nobody knows (CellLate, `late_appends`).
/// What nobody waits for goes on.
#[test]
fn a_group_goes_by_the_first_of_its_deletes_and_commands() {
    let (mut s, l, rest) = Sim::led(3);
    let (n, now) = (rest[0], s.clock(rest[0]));
    let (_, waits) = (s.core(n).queue.clear(), s.core(n).cfg.waits_ms);
    let c = s.core(n);
    // (a clock behind by more than the time would have it at 0 anyhow)
    let ahead = 1_000_000;
    let first = now - 9 + waits - waits / 8;
    let gives = |c: &mut Core<Req>, kind, mono| {
        c.submit(Kind::Delete, vec![], "s".into(), Req::Delete, now);
        c.submit(kind, vec![], "s".into(), Req::Delete, now - 9);
        c.submit(Kind::Append, vec![], "s".into(), Req::Delete, now);
        c.ahead.insert(l, ahead);
        c.mono = mono;
        let mut out = Out::default();
        c.give(now, &mut out);
        let given = out.send.into_iter().map(|(_, p)| match p {
            Peer::Ops(by, _, b) => (by, op::ops(&b, 0).unwrap().len()),
            p => panic!("{p:?}"),
        });
        given.collect::<Vec<_>>()
    };
    let by = first.saturating_add_signed(ahead);
    for kind in [Kind::Command, Kind::Recorded] {
        assert_eq!(gives(c, kind, first - 1), [(by, 3)]);
        assert_eq!(gives(c, kind, first), []);
    }
}

/// Why: an append a follower was asked for goes to the leader with its time, and the leader holds it to
/// that time as it does its own (CellLate's `Forward`): it is not proposed after its client was told that
/// nobody knows. Without it, clients of a follower filled the log of a cell slow for its load as before.
#[test]
fn an_append_a_follower_gave_its_leader_is_not_proposed_past_its_client_s_time() {
    let (mut s, l, rest) = Sim::led(3);
    // (it does not know yet what room the others have, and holds what it has)
    let peers = std::mem::take(&mut s.core(l).peers);
    let n = rest[0];
    let at = s.clock(n);
    s.append(n);
    s.round(n, false);
    s.arrive(&[n, l]);
    s.round(l, false);
    let (last, waits) = (s.core(l).last(), s.core(l).cfg.waits_ms);
    assert_eq!(s.core(l).queue.len(), 1);
    let ops = |c: &mut Core<Req>| -> Vec<Kind> {
        let ops = |g: &Vec<u8>| op::ops(g, op::GROUP_HEAD).unwrap();
        c.queue.iter().flat_map(ops).map(|o| o.kind).collect()
    };
    assert_eq!(ops(s.core(l)), [Kind::Append]);
    s.now += waits;
    assert_eq!(s.core(n).expire(at + 1, at + 1).len(), 1);
    s.core(l).peers = peers;
    (0..5).for_each(|_| s.beat(&[0, 1, 2]));
    let c = s.core(l);
    let of = |i| c.wal.store.whole(i).unwrap().unwrap().data;
    let kinds: Vec<Kind> = (last + 1..=c.applied)
        .flat_map(|i| op::ops(&of(i), op::GROUP_HEAD).unwrap())
        .map(|o| o.kind)
        .filter(|k| *k == Kind::Append)
        .collect();
    assert_eq!(kinds, []);
}

/// Why: a follower that does not know the leader's clock cannot give a time the leader reads: it sends
/// no delete or command, which who asked for may be told is not known while the leader still takes it,
/// and its appends with no time, as before they had one (CellLate covers clocks known to a tick).
#[test]
fn a_follower_that_does_not_know_the_leader_s_clock_sends_its_appends_with_no_time() {
    let (mut s, l, rest) = Sim::led(3);
    let (n, now) = (rest[0], s.clock(rest[0]));
    s.core(n).queue.clear();
    let c = s.core(n);
    c.ahead.remove(&l);
    let mut gives = |kinds: &[Kind]| {
        for &kind in kinds {
            c.submit(kind, vec![], "s".into(), Req::Delete, now);
        }
        let mut out = Out::default();
        c.give(now, &mut out);
        let given = out.send.into_iter().map(|(_, p)| match p {
            Peer::Ops(by, _, b) => (by, op::ops(&b, 0).unwrap().iter().map(|o| o.kind).collect()),
            p => panic!("{p:?}"),
        });
        given.collect::<Vec<(u64, Vec<Kind>)>>()
    };
    assert_eq!(
        gives(&[Kind::Delete, Kind::Append]),
        [(u64::MAX, vec![Kind::Append])]
    );
    assert_eq!(gives(&[Kind::Delete]), []);
}

/// Why: what a node was asked for before it started over may be on its way to a leader still, whatever its
/// tag, so it goes to none again. The first that no leader had yet does, or it would wait in vain.
#[test]
fn what_the_core_before_was_asked_for_is_given_to_no_leader_again() {
    let (mut s, _, rest) = Sim::led(3);
    let now = s.clock(rest[0]);
    let c = s.core(rest[0]);
    let before = Wait {
        req: Req::Delete,
        kind: Kind::Delete,
        head: vec![],
        body: "s".into(),
        at: now,
        given: false,
        with: 7,
        opens: (false, false),
    };
    c.waits_on([(u64::MAX, before)].into_iter().collect());
    // (and none of it is with this core's leader)
    assert_eq!(c.waiting[&u64::MAX].with, 0);
    assert_eq!(c.sent, c.next_tag);
    c.submit(Kind::Delete, vec![], "t".into(), Req::Delete, now);
    // (nor once something else is given up, and the queue made anew)
    let lead = |c: &mut Core<Req>, id| {
        let r = &mut c.raft.as_mut().unwrap().raft;
        std::mem::replace(&mut r.leader_id, id)
    };
    let leader = lead(c, 0);
    c.submit(Kind::Append, vec![], "x".into(), Req::Delete, now - 1);
    assert_eq!(c.expire(0, now).len(), 1);
    let waits = c.own.iter().filter(|t| c.waiting.contains_key(t));
    assert_eq!(waits.count(), 1);
    lead(c, leader);
    c.given = (0, 0);
    let mut out = Out::default();
    c.begin(now, &mut out).unwrap();
    let given = out.send.iter().filter_map(|(_, p)| match p {
        Peer::Ops(_, _, b) => Some(op::ops(b, 0).unwrap().iter().map(|o| o.tag).collect()),
        _ => None,
    });
    assert_eq!(given.collect::<Vec<Vec<u64>>>(), [[c.next_tag - 2]]);
    assert_eq!((out.done.len(), c.waits().0), (0, 2));
}

/// Why: a node that lost its leader for a moment gives up what waited longest. A delete that it had given to that
/// leader is on its way, or in its log: told now that nobody knows, its asker writes again, and the delete may
/// take that.
#[test]
fn what_is_given_up_answers_no_delete_that_its_leader_has() {
    let (mut s, l, rest) = Sim::led(3);
    let n = rest[0];
    let (term, now) = (s.core(n).term(), s.clock(n));
    let c = s.core(n);
    // (one is given, and its leader's answer is not here yet; three more come once it hears nothing)
    c.submit(Kind::Delete, vec![], "s".into(), Req::Delete, now);
    let mut out = Out::default();
    c.begin(now, &mut out).unwrap();
    assert!(matches!(out.send[..], [(to, Peer::Ops(..))] if to == l));
    c.forget();
    assert_eq!(c.leader(), None);
    // (those that no leader had, from the first on)
    assert_eq!(c.next_tag, c.sent);
    for of in ["t", "u"] {
        c.submit(Kind::Delete, vec![], of.into(), Req::Delete, now);
    }
    c.submit(Kind::Append, vec![], "x".into(), Req::Delete, now - 1);
    assert_eq!(c.expire(0, now).len(), 1);
    // its leader is there again, in the same term: the two that wait still go to it, alone, and none is answered
    let mut ms = 0;
    while s.core(n).leader().is_none() {
        ms += 2;
        let at = s.now + ms;
        s.core(l).tick(at);
        s.round(l, false);
        s.deliver(l, n);
        assert!(ms < 1000);
    }
    let c = s.core(n);
    assert_eq!((c.leader(), c.term()), (Some(l), term));
    let mut out = Out::default();
    c.begin(now, &mut out).unwrap();
    assert!(out.done.is_empty(), "answered: {}", out.done.len());
    assert_eq!(c.waits().0, 3);
    let [(to, Peer::Ops(_, _, b))] = &out.send[..] else {
        panic!("{:?}", out.send);
    };
    let ops = op::ops(b, 0).unwrap();
    let of: Vec<_> = ops.iter().map(|o| b[o.at + o.len - 1]).collect();
    assert_eq!(*to, l);
    assert_eq!(of, b"tu");
}

/// Why: a node that applies what it is asked a while after it is answered is not cut off. If it kept one
/// answer of those it has yet to come to, its lease would end each time that one took long.
#[test]
fn a_node_that_lags_keeps_its_lease() {
    let mut s = Sim::new(0);
    while !s.core(0).formed() || s.core(0).applied == 0 {
        s.step(false);
    }
    let c = s.core(0);
    (c.lease, c.mono) = (None, 10_000);
    c.named.clear();
    let at = c.applied;
    // (asked each second, and applied 2.5 s after)
    for i in 1..20 {
        c.mono = 10_000 + i * 1000;
        c.named(c.mono, at + i);
        c.mono += 500;
        c.applied = at + i.saturating_sub(2);
        assert_eq!(c.fresh(), i > 2, "{i}");
        assert!(c.named.len() <= 3);
    }
    c.mono += LEASE;
    assert!(!c.fresh());
}

/// Why: a node that asked no sooner than its lease ran out would refuse its clients every three seconds.
/// It asks while two more questions fit in it, and one that has none asks sooner.
#[test]
fn a_node_asks_again_well_before_its_lease_is_over() {
    let mut s = Sim::new(0);
    while !s.core(0).formed() {
        s.step(false);
    }
    let c = s.core(0);
    c.named.clear();
    let mut asks = |lease: Option<u64>, after: u64| {
        (c.lease, c.renewed, c.mono) = (lease, Some(10_000), 10_000 + after);
        c.tick(0);
        c.renewed == Some(c.mono)
    };
    assert!(!asks(Some(10_000), 999));
    assert!(asks(Some(10_000), 1000));
    assert!(!asks(None, 199));
    assert!(asks(None, 200));
    // (over to the millisecond)
    (c.lease, c.mono) = (Some(10_000), 10_000 + LEASE);
    assert!(!c.fresh());
}

/// Why: a cell that nobody writes to would store a segment for each time it says to itself, for good. What
/// a client had it do is the archive's to have.
#[test]
fn what_the_cell_says_to_itself_is_not_owed_to_the_archive() {
    // (nodes are numbered from 0 on, and no client's op has tag 0)
    for (kind, origin, tag, owed) in [
        (Kind::Command, 0, 0, false),
        (Kind::Command, 0, 7, true),
        (Kind::Command, 1, 7, true),
        (Kind::Drop, 0, 0, false),
        (Kind::Append, 0, 0, true),
    ] {
        let mut b = 5u64.to_le_bytes().to_vec();
        op::put(&mut b, kind, origin, tag, &[b"x"]);
        assert_eq!(super::clients(&b), owed, "{kind:?} of {origin}, {tag}");
    }
}

/// Rounds of `n` till it has nothing to do but wait for its disk; what they say goes out. And how many
/// requests they answered.
fn goes_on(s: &mut Sim, n: u32) -> usize {
    let mut done = 0;
    for _ in 0..50 {
        let now = s.now;
        let Node {
            core: Some(c), out, ..
        } = &mut s.nodes[n as usize]
        else {
            unreachable!()
        };
        let more = c.begin(now, out).unwrap();
        done += out.done.drain(..).filter(|a| a.done.is_some()).count();
        if !more {
            // (what a write that is done allows is said all the same)
            s.flush(n);
            break;
        }
        c.hand(out).unwrap();
        done += out.done.drain(..).filter(|a| a.done.is_some()).count();
        s.flush(n);
    }
    done
}

fn writes(s: &mut Sim, n: u32) {
    while s.core(n).wal.writer.write() {}
}

/// Why: an ack names the leader's disk, and what is applied goes in the table's snapshot: neither may
/// be of an entry that this disk could lose (rule `applies_held` of `CellSync`), though the two others
/// have it and it is committed. And its followers are told of no disk that has not got it.
#[test]
fn a_leader_answers_for_no_entry_that_its_own_disk_has_yet_to_write() {
    let (mut s, l, rest) = Sim::led(3);
    (0..5).for_each(|_| s.beat(&[0, 1, 2]));
    s.in_order = true;
    let had = s.core(l).last();
    s.append(l);
    assert_eq!(goes_on(&mut s, l), 0);
    for &n in &rest {
        s.arrive(&[n]);
        (0..8).for_each(|_| s.deliver(l, n));
        s.round(n, false);
        (0..8).for_each(|_| s.deliver(n, l));
    }
    assert_eq!(goes_on(&mut s, l), 0);
    let committed = |c: &mut Core<Req>| c.raft.as_ref().unwrap().raft.raft_log.committed;
    assert!(committed(s.core(l)) > had);
    let c = s.core(l);
    assert_eq!((c.applied, c.say().end), (had, had));
    assert!(s.core(l).syncing() && !s.core(l).due());
    writes(&mut s, l);
    assert!(s.core(l).due());
    assert_eq!(goes_on(&mut s, l), 1);
    let c = s.core(l);
    assert!(c.applied > had && c.say().end > had && !c.syncing());
}

/// Why: a vote that a crash takes back is given twice, and two lead in one term (rule `votes_held`).
#[test]
fn a_vote_is_given_once_the_disk_has_it() {
    let (mut s, l, rest) = Sim::led(3);
    let (asks, votes) = (rest[0], rest[1]);
    s.stop(l);
    let term = s.core(votes).term();
    let gives = |s: &mut Sim| {
        s.arrive(&[asks]);
        (0..8).for_each(|_| s.deliver(asks, votes));
        goes_on(s, votes);
    };
    for i in 0.. {
        assert!(i < 1_000, "nobody asks");
        s.now += 10;
        let now = s.now;
        s.tick(asks, now);
        s.tick(votes, now);
        gives(&mut s);
        if s.core(votes).term() > term {
            break;
        }
        (0..8).for_each(|_| s.deliver(votes, asks));
        s.round(asks, false);
    }
    // (it has the vote to write, and its word is held)
    assert!(s.core(votes).syncing());
    (0..8).for_each(|_| s.deliver(votes, asks));
    s.round(asks, false);
    assert!(!s.core(asks).leads());
    writes(&mut s, votes);
    goes_on(&mut s, votes);
    (0..8).for_each(|_| s.deliver(votes, asks));
    s.arrive(&[asks]);
    let got = (s.state(asks), s.state(votes), s.core(votes).term());
    assert!(s.core(asks).leads(), "{got:?}");
}

/// Why: a disk behind its node owes more with each round, and all that is in memory: what comes is
/// one group once it has caught up with some. In rounds, and in bytes.
#[test]
fn a_leader_takes_no_more_in_than_its_disk_may_owe() {
    let (mut s, l, _) = Sim::led(3);
    let submit = |s: &mut Sim, len: usize| {
        let now = s.now;
        let b = vec![1u8; len];
        s.core(l)
            .submit(Kind::Drop, vec![], b.into(), Req::Delete, now);
        let mut out = Out::default();
        let c = s.core(l);
        c.has(Some(1 << 40), u64::MAX, 0);
        if c.begin(now, &mut out).unwrap() {
            c.hand(&mut out).unwrap();
        }
        c.own.len()
    };
    writes(&mut s, l);
    goes_on(&mut s, l);
    for n in 0..UNDER_WAY {
        assert_eq!(s.core(l).wal.under_way(), n);
        assert_eq!(submit(&mut s, 10), 0);
    }
    assert_eq!(submit(&mut s, 10), 1);
    assert_eq!(submit(&mut s, 10), 2);
    // (what waits for the disk is no work)
    assert!(s.core(l).busy() && !s.core(l).due());
    writes(&mut s, l);
    assert!(s.core(l).due());
    assert_eq!(submit(&mut s, 10), 0);
    assert_eq!(s.core(l).wal.under_way(), 1);
    // and a round that has nothing to write is none that is under way
    let mut out = Out::default();
    s.core(l).raft.as_mut().unwrap().ping();
    let now = s.now;
    assert!(s.core(l).begin(now, &mut out).unwrap());
    s.core(l).hand(&mut out).unwrap();
    assert_eq!(s.core(l).wal.under_way(), 1);
    s.core(l).wal.writer.bytes.store(AHEAD - 1, Relaxed);
    assert!(!s.core(l).busy());
    s.core(l).wal.writer.bytes.store(AHEAD, Relaxed);
    assert!(s.core(l).busy());
}

/// Why: an entry that is under way takes room that the disk still shows as free: a leader that took more
/// on the strength of it would fill the disk (rule `counts_queued` of `CellRoom`).
#[test]
fn what_is_under_way_to_the_disk_is_no_room() {
    let (mut s, l, _) = Sim::led(3);
    let look = |s: &mut Sim| {
        let c = s.core(l);
        c.has(Some(1 << 30), u64::MAX, 0);
        (c.spare, c.left, c.wal.owes())
    };
    writes(&mut s, l);
    let was = look(&mut s);
    assert_eq!(was.2, 0);
    s.append(l);
    goes_on(&mut s, l);
    let now = look(&mut s);
    assert!(now.2 > 256);
    assert_eq!((was.0 - now.0, was.1 - now.1), (now.2 as i64, now.2));
    writes(&mut s, l);
    assert_eq!(look(&mut s), was);
}

/// Why: a disk that failed a sync may have lost what it took. The node ends, and what waited for that
/// write is never said (rule `fail_stops`).
#[test]
fn nothing_is_said_after_a_write_that_failed() {
    let (mut s, l, rest) = Sim::led(3);
    let f = rest[0];
    s.append(l);
    goes_on(&mut s, l);
    (0..8).for_each(|_| s.deliver(l, f));
    goes_on(&mut s, f);
    assert!(s.core(f).syncing());
    s.links.values_mut().for_each(|l| l.clear());
    s.core(f).wal.writer.fail();
    let now = s.now;
    let mut out = Out::default();
    let c = s.core(f);
    // (and it says why, whoever looked before)
    assert!(c.due() && c.due());
    let why = c.begin(now, &mut out).unwrap_err().to_string();
    assert_eq!(why, "the disk is gone");
    assert!(c.wait(&mut out).is_err());
    assert!(out.send.is_empty() && out.done.is_empty() && c.syncing());
}

/// Why: a round that drops segments writes what is under way itself. Were that not told, the next write
/// would be taken for as old as it, and a leader with a healthy disk fall silent.
#[test]
fn a_round_that_drops_is_told_of_what_it_wrote() {
    let (mut s, l, _) = Sim::led(3);
    writes(&mut s, l);
    s.append(l);
    goes_on(&mut s, l);
    let now = s.now;
    let c = s.core(l);
    assert!(c.syncing());
    c.sealed_drop.0 = c.unlinked + 1;
    c.begin(now, &mut Out::default()).unwrap();
    assert!(!c.syncing());
}

/// Why: a loop that waits for a large round's sync takes nothing in meanwhile; a small one's costs less
/// than to hand it over, but not behind another, whose sync it would wait for too.
#[test]
fn a_round_is_waited_for_if_it_is_small_and_alone() {
    let (mut s, l, _) = Sim::led(3);
    writes(&mut s, l);
    goes_on(&mut s, l);
    let now = s.now;
    let c = s.core(l);
    let mut out = Out::default();
    c.cfg.log.segment_size = 4 << 20;
    c.has(Some(1 << 40), u64::MAX, 0);
    let mut round = |c: &mut Core<Req>, len| {
        c.submit(Kind::Drop, vec![], vec![1u8; len].into(), Req::Delete, now);
        assert!(c.begin(now, &mut out).unwrap());
        let waits = c.in_line();
        c.hand(&mut out).unwrap();
        waits
    };
    assert!(!round(c, 2048));
    assert!(!round(c, 10));
    c.wal.wait().unwrap();
    assert!(round(c, 1500));
    // (and one of just so much is not small)
    c.wal.wait().unwrap();
    c.told(&mut Out::default()).unwrap();
    c.submit(Kind::Drop, vec![], vec![1u8; 1500].into(), Req::Delete, now);
    assert!(c.begin(now, &mut Out::default()).unwrap());
    let of = |r: &Ready| r.entries().iter().map(|e| e.data.len() as u64).sum::<u64>();
    let len = of(c.ready.as_ref().unwrap());
    c.cfg.log.segment_size = len << 11;
    assert!(!c.in_line());
    c.cfg.log.segment_size = (len + 1) << 11;
    assert!(c.in_line());
}

/// Why: a group is one entry, and one that outgrows its bound is of more than a segment takes, or a peer
/// reads. Ops that fit together go together, though: each entry is a write to the disk.
#[test]
fn ops_share_a_group_up_to_its_bound() {
    let (mut s, _, rest) = Sim::led(0);
    let c = s.core(rest[0]);
    let most = GROUP.min(c.most() / 2);
    // (with a head and without, and of all sizes against the bound)
    for (head, body) in [
        (0, most / 8),
        (30, most / 8),
        (30, 1),
        (0, most / 2),
        (9, most),
    ] {
        c.queue.clear();
        for _ in 0..40 {
            let (head, body) = (vec![1; head], vec![2; body].into());
            c.submit(Kind::Claim, head, body, Req::Delete, 0);
            // (what it may have with the leader is no bound here)
            c.with = 0;
            c.enqueue();
        }
        let one = op::OP_HEAD + head + body;
        let fit = ((most - op::GROUP_HEAD) / one).max(1);
        let ops = |g: &Vec<u8>| op::ops(g, op::GROUP_HEAD).unwrap().len();
        let want: Vec<_> = (0..40).step_by(fit).map(|i| fit.min(40 - i)).collect();
        assert_eq!(
            c.queue.iter().map(ops).collect::<Vec<_>>(),
            want,
            "{head} {body}"
        );
    }
}

/// Why: a held group goes by its earliest delete, command or append. What nobody waits for, the leader's own
/// command, stays in it: without that its streams' floors rise 5 s later. The cost: a newer delete or append
/// goes with the older, and who asked is told that nobody knows. (It is safe, and takes a cell that is short of
/// room, or slow for its load, so long)
#[test]
fn a_late_delete_takes_the_newer_ones_of_its_group_along_and_no_more() {
    let (mut s, l, _) = Sim::led(0);
    let now = s.clock(l);
    let c = s.core(l);
    // (it does not know what room the others have, and holds what it has)
    c.peers.clear();
    c.queue.clear();
    op::put(c.group(op::OP_HEAD + 1), Kind::Command, 0, 0, &[b"x"]);
    for (kind, at) in [(Kind::Delete, 0), (Kind::Delete, now), (Kind::Append, now)] {
        c.submit(kind, vec![], "s".into(), Req::Delete, at);
    }
    let waits = c.cfg.waits_ms - c.cfg.waits_ms / 8;
    let mut held = |mono| {
        c.mono = mono;
        c.give(now, &mut Out::default());
        let ops = |g: &Vec<u8>| op::ops(g, op::GROUP_HEAD).unwrap();
        let ops: Vec<_> = c.queue.iter().flat_map(ops).collect();
        ops.iter().map(|o| o.kind).collect::<Vec<_>>()
    };
    use Kind::*;
    assert_eq!(held(waits - 1), [Command, Delete, Delete, Append]);
    assert_eq!(held(waits), [Command]);
    assert_eq!(held(u64::MAX - 1), [Command]);
}

/// Why: an append that waits in the leader's queue past its client's time is not proposed after it
/// (CellLate, `NotAfterUnknown`): its client was told that nobody knows what became of it, and sends
/// it again. Proposed all the same, it was logged beside its new copy, and a cell whose disk is slow
/// for the load filled its log with what it had answered (rules `late_appends`, `margin`, `at_leader`).
#[test]
fn an_append_queued_past_its_client_s_time_is_not_proposed() {
    let (mut s, l, _) = Sim::led(0);
    let now = s.clock(l);
    let c = s.core(l);
    // (it does not know what room the others have, and holds what it has)
    c.peers.clear();
    c.queue.clear();
    c.submit(Kind::Append, vec![], "s".into(), Req::Delete, now);
    let waits = c.cfg.waits_ms - c.cfg.waits_ms / 8;
    let mut held = |mono| {
        c.mono = mono;
        c.give(now, &mut Out::default());
        let ops = |g: &Vec<u8>| op::ops(g, op::GROUP_HEAD).unwrap();
        let ops: Vec<_> = c.queue.iter().flat_map(ops).collect();
        ops.iter().map(|o| o.kind).collect::<Vec<_>>()
    };
    assert_eq!(held(now + waits - 1), [Kind::Append]);
    assert_eq!(held(now + waits), []);
}

/// Why: a node that is not yet formed has no Raft to step, though it has stopped waiting for its
/// peers (`go_on`, after `ALONE` with one away): a Raft message from a peer is dropped, not taken
/// for a fault of the node or of its peer.
#[test]
fn a_node_not_yet_formed_drops_a_raft_message() {
    let mut s = Sim::new(3);
    let (n, from) = (0, 1);
    let Node { core, out, .. } = &mut s.nodes[n as usize];
    let c = core.as_mut().unwrap();
    assert!(c.raft.is_none() && !c.formed());
    // (as `go_on` leaves it once it waited out the one away)
    c.unheard.clear();
    let mut m = Message {
        to: c.me,
        from: c.me,
        term: 1,
        ..Message::default()
    };
    m.set_msg_type(MessageType::MsgHeartbeat);
    c.heard(from, Peer::Raft(Box::new(m), 0, 0, Shows::default()), out)
        .unwrap();
    assert!(c.raft.is_none() && !c.formed());
}

/// Why: the oldest entry that the archive has not is how far behind the archive is said to be. Once
/// read, it is that entry's time till the archive has it, though the entry stops reading: one that
/// rots after it was counted makes the archive no less behind. (And each entry is read once.)
#[test]
fn what_the_archive_lacks_is_counted_from_an_entry_that_rotted_after_it_was_read() {
    let mut s = Sim::new(0);
    s.in_order = true;
    for i in 0..300 {
        s.append(i % N);
        turn(&mut s);
    }
    let c = s.core(0);
    let time = |c: &Core<Req>, i| {
        let b = c.wal.store.entry(i).unwrap()?;
        clients(&b).then(|| u64_at(&b, 0)).flatten()
    };
    let of: Vec<(u64, u64)> = (1..c.applied / 2)
        .filter_map(|i| Some((i, time(c, i)?)))
        .collect();
    // (one whose next has another time: else what comes after it would say the same)
    let at = of.windows(2).find(|w| w[0].1 != w[1].1).unwrap()[0];
    c.table.left.stored = at.0 - 1;
    assert_eq!(c.unstored(), Some(at));
    rot(&s, 0, at.0);
    assert_eq!(s.core(0).unstored(), Some(at));
}

/// Why: a leader's op joins the group that it fits in: one of its own is another entry, and a sync on
/// every disk, for the time that it says. One that does not fit has a group of its own, or the entry
/// would be past what a node takes.
#[test]
fn the_time_that_a_leader_says_joins_the_group_it_fits_in() {
    use crate::edition::model::Names;
    let mut s = Sim::new(0);
    let c = s.core(0);
    let keep = ("keep:s:100".to_string(), 1, 0, 1);
    c.table.edition = Box::new(Names(vec![keep], Default::default()));
    c.table.newest_ms = 1;
    let now = 10_000;
    let said = c
        .table
        .edition
        .ages(now, 1, c.cfg.retention_interval_ms)
        .unwrap();
    let (most, op) = (GROUP.min(c.most() / 2), op::OP_HEAD + said.len());
    for room in 0..2 * op {
        let mut g = u64::MAX.to_le_bytes().to_vec();
        let body = vec![0; most - room - g.len() - op::OP_HEAD];
        op::put(&mut g, Kind::Command, 1, 1, &[&body]);
        c.queue = vec![g];
        c.age(now);
        let fits = room >= op;
        assert_eq!(c.queue.len(), if fits { 1 } else { 2 }, "{room} bytes left");
        assert!(c.queue.iter().all(|g| g.len() <= most), "{room}");
    }
}

/// Why: the cell's own batches are numbered by its own writer, the same on each of its nodes and on
/// no other cell's (`edition::writer`), and one may be due by the leader's clock: an edition is
/// asked for its next with both.
#[test]
fn an_edition_is_asked_for_the_cell_s_batch_with_the_leader_s_clock_and_the_cell_s_writer() {
    type Asked = std::sync::Arc<std::sync::Mutex<Vec<(u64, String)>>>;
    struct Asks(Asked);
    impl crate::edition::State for Asks {
        fn apply(&mut self, _: &[u8], _: (u64, u64)) -> anyhow::Result<Result<(), String>> {
            Ok(Ok(()))
        }
        fn save(&self) -> Vec<u8> {
            vec![]
        }
        fn any(&self) -> &dyn std::any::Any {
            self
        }
        fn due(&self, _: &dyn Fn(&str) -> bool, now_ms: u64, writer: &str) -> Option<Bytes> {
            self.0.lock().unwrap().push((now_ms, writer.into()));
            None
        }
    }
    let (mut s, l, _) = Sim::led(0);
    let asked = Asked::default();
    s.core(l).table.edition = Box::new(Asks(asked.clone()));
    let from = s.now;
    (0..200).for_each(|_| s.beat(&[0, 1, 2]));
    let asked = asked.lock().unwrap().clone();
    let writer = crate::edition::writer(&s.core(l).disk.formed);
    assert!(
        !writer.is_empty() && asked.iter().all(|(_, w)| *w == writer),
        "{asked:?}"
    );
    // (the clock its tick was given)
    let clock = asked.iter().map(|a| a.0);
    assert!(
        !asked.is_empty() && clock.into_iter().all(|ms| ms > from && ms <= s.now),
        "{asked:?}"
    );
}

/// Why: an operator sees by a node's count of passes that retention runs on it. Only the leader
/// says what goes, by its own log's bytes, and a follower's are not quite the same (its seals, its
/// last segment): it may be a little past its cap when the leader is not, and no drop comes in a
/// quiet cell. Were its pass to wait for its own log to be under the cap, its count would stop
/// for good (storage.feature, the cluster whose logs fill).
#[test]
fn every_node_counts_a_pass_once_it_applied_the_cell_s_drop_by_cap() {
    for seed in 0..4u64 {
        let mut s = Sim::new(seed);
        (0..N).for_each(|n| s.stop(n));
        (s.segment, s.retains, s.bulk) = (32 << 10, Some(256 << 10), 1000);
        s.in_order = true;
        (0..N).for_each(|n| s.start(n));
        // (no pass counts while a drop the node applied is not done, nor at the leader while its
        // log is past its bounds; each of those is seen)
        let mut seen = [false; 2];
        let mut check = |s: &mut Sim| {
            let now = s.now;
            for n in 0..N {
                let c = s.core(n);
                let to = c.sealed_drop.0;
                let undone = to < c.table.left.oldest || to > c.unlinked;
                let over = c.leads() && c.over(now).is_some();
                let retained = c.retained(now);
                assert!(!(retained && (undone || over)), "seed {seed}, node {n}");
                seen[0] |= undone;
                seen[1] |= over && !undone;
            }
        };
        for i in 0..6000 {
            turn(&mut s);
            s.append(i % N);
            check(&mut s);
        }
        let mut passed = [false; N as usize];
        for _ in 0..3000 {
            turn(&mut s);
            check(&mut s);
            let now = s.now;
            (0..N).for_each(|n| passed[n as usize] |= s.core(n).retained(now));
        }
        assert!(seen.iter().all(|&s| s), "seed {seed}: {seen:?}");
        let leader = s.core(0).leader();
        let oldest: Vec<u64> = (0..N).map(|n| s.core(n).table.left.oldest).collect();
        assert!(oldest[0] > 1, "seed {seed}: nothing was dropped");
        assert!(
            oldest.iter().all(|&o| o == oldest[0]),
            "seed {seed}: {oldest:?}"
        );
        assert!(
            passed.iter().all(|&p| p),
            "seed {seed}: {passed:?}, {leader:?} leads"
        );
    }
}

/// Every message on the way from `from` to `to`, in order.
fn all_of(s: &mut Sim, from: u32, to: u32) {
    while s.links.get(&(from, to)).is_some_and(|l| !l.is_empty()) {
        s.deliver(from, to);
    }
}

/// `k` ticks of node `n`, each with its round.
fn ticks(s: &mut Sim, n: u32, k: u32) {
    for _ in 0..k {
        s.now += 10;
        let now = s.clock(n);
        s.core(n).mono = now;
        s.tick(n, now);
        s.round(n, false);
    }
}

/// A cell of three, on links that keep their order, that node 2 leads.
fn led_by_two() -> Sim {
    for seed in 0..40 {
        let mut s = Sim::new(seed);
        s.in_order = true;
        if s.settle() == 2 {
            return s;
        }
    }
    panic!("no seed of 40 has node 2 lead");
}

fn unseen(s: &mut Sim, all: u64, x: u32) {
    let (a, f) = (s.core(x).applied, s.core(x).fresh());
    assert!(
        !(f && all > a),
        "Unseen: all through {all}, node {x} shows {a}"
    );
}

/// Why: what a node that led said of every member is its word only while it leads, in its term: one
/// that has stepped down says how far it applied, which a follower that still takes it for its leader
/// would take for what every member applied (rule `leader_word` of `CellDeleteAck`).
#[test]
fn a_deposed_leader_s_word_is_nobody_s() {
    let mut s = led_by_two();
    let (l, n, m) = (2, 0, 1);
    (0..30).for_each(|_| s.turn(&[]));
    s.append(l);
    s.round(l, false);
    all_of(&mut s, l, n);
    all_of(&mut s, l, m);
    s.round(n, false);
    s.round(m, false);
    all_of(&mut s, n, l);
    all_of(&mut s, m, l);
    ticks(&mut s, l, 1);
    all_of(&mut s, l, m);
    s.round(m, false);
    s.core(m).barrier(u64::MAX);
    s.round(m, false);
    ticks(&mut s, n, 5);
    ticks(&mut s, m, 5);
    all_of(&mut s, n, m);
    s.round(m, false);
    all_of(&mut s, m, n);
    s.round(n, false);
    all_of(&mut s, l, n);
    s.round(n, false);
    s.now += 5;
    all_of(&mut s, m, l);
    all_of(&mut s, n, l);
    s.round(l, false);
    all_of(&mut s, l, m);
    let all = s.core(m).done_by_all();
    unseen(&mut s, all, n);
}

/// Why: a pre-vote is of a term that nobody is in yet: what it says a node may show is of no term
/// that leads, and the node may take an answer of the old leader's after it (rule `terms` of
/// `CellDeleteAck`).
#[test]
fn what_a_pre_vote_says_counts_in_no_term() {
    let mut s = led_by_two();
    let (l, m, n) = (2, 0, 1);
    (0..30).for_each(|_| s.turn(&[]));
    s.stop(m);
    s.start(m);
    for _ in 0..200 {
        ticks(&mut s, l, 1);
        all_of(&mut s, l, n);
        s.round(n, false);
        all_of(&mut s, n, l);
        all_of(&mut s, n, m);
        all_of(&mut s, m, n);
        all_of(&mut s, l, m);
        s.round(m, false);
        all_of(&mut s, m, l);
        s.round(l, false);
        if s.core(m).applied == s.core(l).applied && s.core(m).leader() == Some(l) {
            break;
        }
    }
    s.core(m).barrier(u64::MAX);
    s.round(m, false);
    all_of(&mut s, m, l);
    ticks(&mut s, l, 1);
    all_of(&mut s, l, n);
    s.round(n, false);
    all_of(&mut s, n, l);
    s.round(l, false);
    let to = s.core(n).me;
    s.core(l).raft.as_mut().unwrap().transfer_leader(to);
    for _ in 0..4 {
        s.round(l, false);
        all_of(&mut s, l, n);
        s.round(n, false);
        all_of(&mut s, n, l);
    }
    ticks(&mut s, m, 6);
    all_of(&mut s, m, n);
    s.append(n);
    for _ in 0..4 {
        ticks(&mut s, n, 1);
        all_of(&mut s, n, l);
        s.round(l, false);
        all_of(&mut s, l, n);
    }
    let all = s.core(n).done_by_all();
    all_of(&mut s, l, m);
    s.round(m, false);
    unseen(&mut s, all, m);
}
