//! What one node's core promises in places that the cell model does not tell apart: found by the
//! mutants of `core.rs`, each test by what goes wrong without the line.
use super::*;
use leader0_wire::proto::{Batch, LogId};

/// A node of a cell of one, its files under `dir`.
fn config(dir: &Path) -> Config {
    Config {
        node: 0,
        nodes: vec![0],
        log: leader0_storage::Config {
            segment_size: 16 << 10,
            spares: 0,
            ..leader0_storage::Config::new(dir.join(LOG))
        },
        dir: dir.into(),
        segment: (1 << 20, 1 << 30),
        retention_bytes: None,
        retention_ms: None,
        archive: None,
        keeps: Default::default(),
        remotes: BTreeMap::new(),
        retention_interval_ms: 200,
        waits_ms: 800,
        dedup: None,
        shares: Default::default(),
        max_writer_logs_per_stream: LOGS_MAX as u64,
    }
}

/// A cell of this node alone, and it leads.
fn alone_leads(dir: &Path) -> Core<()> {
    let mut c = Core::open(config(dir), 1).unwrap();
    rounds(&mut c, 1000);
    assert!(c.leads());
    c
}

fn rounds(c: &mut Core<()>, now: u64) {
    loop {
        let mut out = Out::default();
        if !c.begin(now, &mut out).unwrap() {
            return;
        }
        c.sync(&mut out).unwrap();
    }
}

fn append(c: &mut Core<()>, first: u64, at: u64) {
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let b = Batch::encode(&log, first, &[(first, b"x")]).unwrap();
    // (`at` is the entry's time, by the clock it is stamped with; it waits by the core's own)
    let mono = c.mono;
    c.submit(Kind::Append, vec![], b, (), mono);
    rounds(c, at);
}

/// Why: a delete or a command that a leader takes after who asked was told that nobody knows would
/// happen behind their back. So it says how long it may be taken: seven eighths of the wait, the
/// rest for clocks that do not run alike. So does an append: one taken after its client was told
/// so is logged beside the copy the client sends again (CellLate, `NotAfterUnknown`). What the leader
/// does by itself has no time.
#[test]
fn an_op_that_happens_once_may_be_taken_for_seven_eighths_of_its_wait() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = alone_leads(dir.path());
    c.submit(Kind::Delete, vec![], Bytes::new(), (), 10_000);
    c.enqueue();
    assert_eq!(by(c.queue.last().unwrap()), 10_700);
    c.queue.clear();
    c.submit(Kind::Append, vec![], Bytes::new(), (), 10_000);
    c.enqueue();
    assert_eq!(by(c.queue.last().unwrap()), 10_700);
    c.queue.clear();
    c.submit(Kind::Claim, vec![], Bytes::new(), (), 10_000);
    c.enqueue();
    assert_eq!(by(c.queue.last().unwrap()), u64::MAX);
}

/// Why: an entry that the log or a peer refuses for its size stops the cell. The largest op taken
/// leaves room for the record's head, and what the drop and the disk are to have free follows the
/// files that are made beside the old ones.
#[test]
fn the_sizes_a_node_keeps_free_follow_its_files() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = alone_leads(dir.path());
    assert_eq!(c.most(), (c.wal.most() - 512).min(op::MAX_BODY));
    assert!(c.most() < c.wal.most());
    c.snap = 100_000;
    let roll = c.cfg.log.segment_size * 3 + (64 << 10);
    assert_eq!(c.beside(), c.cfg.log.segment_size + 100_000);
    assert_eq!(c.a_step(), roll + c.segs.old_len() + 100_000);
    assert_eq!(c.keep(0), roll + c.a_step());
    assert_eq!(c.keep(1 << 30), (1 << 30) + c.a_step());
}

/// Why: an answer to a barrier gives a lease for `LEASE` from when it was asked. One per entry is
/// kept, the latest asked, and one that is too old to give a lease is let go of: a node that lags
/// would else keep every answer it ever had.
#[test]
fn a_barrier_s_answer_is_kept_once_an_entry_and_no_longer_than_it_gives_a_lease() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = alone_leads(dir.path());
    // (entries it has not applied)
    let (a, b) = (c.applied + 100, c.applied + 200);
    c.named.clear();
    c.mono = 0;
    c.named(5, a);
    c.named(3, a);
    assert_eq!(c.named, [(5, a)]);
    c.named(7, b);
    assert_eq!(c.named, [(5, a), (7, b)]);
    c.mono = 5 + LEASE;
    c.pass();
    assert_eq!(c.named, [(7, b)]);
}

/// Why: how old the oldest thing that the archive lacks is, is what the operator is paged on. It
/// is the time of the first entry of clients' writes past what is stored, and nothing when all is.
#[test]
fn what_the_archive_lacks_is_counted_from_its_first_write() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = alone_leads(dir.path());
    assert_eq!(c.unstored(), None);
    append(&mut c, 0, 5000);
    assert_eq!(c.unstored().map(|u| u.1), Some(5000));
    append(&mut c, 1, 6000);
    assert_eq!(c.unstored().map(|u| u.1), Some(5000));
    let upto = c.applied;
    c.stored(1, upto);
    rounds(&mut c, 7000);
    assert_eq!(c.unstored(), None);
    append(&mut c, 2, 9000);
    assert_eq!(c.unstored().map(|u| u.1), Some(9000));
}

/// Why: an entry goes in one record of the log. Ops share one while they fit, to the byte, head
/// and body both counted: one more byte begins the next.
#[test]
fn ops_share_an_entry_while_they_fit_it_to_the_byte() {
    let dir = tempfile::tempdir().unwrap();
    let mut c = alone_leads(dir.path());
    let most = GROUP.min(c.most() / 2);
    let first = op::OP_HEAD + 100 + 200;
    let room = most - (op::GROUP_HEAD + first) - op::OP_HEAD;
    for (more, groups) in [(0, 1), (1, 2)] {
        c.queue.clear();
        let body = |n: usize| Bytes::from(vec![0; n]);
        c.submit(Kind::Append, vec![0; 100], body(200), (), 0);
        c.submit(Kind::Append, vec![0; 100], body(room - 100 + more), (), 0);
        c.enqueue();
        assert_eq!(c.queue.len(), groups, "{more} past the entry");
    }
}

/// Why: its term is what tells one leader's doings from the next one's (`note`, `to_store`): a
/// node that says another does the new leader's work twice or not at all.
#[test]
fn a_node_that_starts_again_leads_a_later_term() {
    let dir = tempfile::tempdir().unwrap();
    let first = alone_leads(dir.path()).term();
    let c = alone_leads(dir.path());
    assert!(c.term() > first, "{} after {first}", c.term());
    // (and a cell of one has nobody else to ask for an entry that does not read)
    assert!(c.peers_of().is_empty());
}

/// Three nodes that pass each other's words on at once, but for those of a node in `cut`.
struct Three {
    nodes: Vec<Core<()>>,
    cut: Vec<u32>,
    now: u64,
    _dir: tempfile::TempDir,
}

impl Three {
    fn new() -> Three {
        let dir = tempfile::tempdir().unwrap();
        let open = |n: u32| {
            let at = dir.path().join(n.to_string());
            std::fs::create_dir_all(&at).unwrap();
            let cfg = Config {
                node: n,
                nodes: vec![0, 1, 2],
                ..config(&at)
            };
            Core::open(cfg, n as u64 + 1).unwrap()
        };
        let nodes = (0..3).map(open).collect();
        let mut s = Three {
            nodes,
            cut: vec![],
            now: 1000,
            _dir: dir,
        };
        for _ in 0..1000 {
            s.step();
            if s.nodes.iter().all(|c| c.formed()) && s.leader().is_some() {
                // (and each has heard the others out)
                (0..10).for_each(|_| s.step());
                return s;
            }
        }
        panic!("no cell");
    }

    fn leader(&self) -> Option<usize> {
        self.nodes.iter().position(|c| c.leads())
    }

    /// A tick: each says what it is, does its rounds, and what it sends arrives.
    fn step(&mut self) {
        self.now += TICK_MS;
        let mut sent = vec![];
        for (from, c) in self.nodes.iter_mut().enumerate() {
            let said = c.say();
            sent.extend((0..3).map(|to| (from as u32, to, Peer::Said(said.clone()))));
            c.tick(self.now);
        }
        loop {
            for (from, to, p) in std::mem::take(&mut sent) {
                if from != to && !self.cut.contains(&from) && !self.cut.contains(&to) {
                    let mut out = Out::default();
                    self.nodes[to as usize].heard(from, p, &mut out).unwrap();
                    sent.extend(out.send.into_iter().map(|(n, p)| (to, n, p)));
                }
            }
            for (from, c) in self.nodes.iter_mut().enumerate() {
                let mut out = Out::default();
                if c.begin(self.now, &mut out).unwrap() {
                    c.sync(&mut out).unwrap();
                }
                sent.extend(out.send.into_iter().map(|(n, p)| (from as u32, n, p)));
            }
            if sent.is_empty() {
                return;
            }
        }
    }
}

/// Why: the leader's `behind` is what an operator reads as entries not on every disk, and what a
/// stop waits for: it counts them while a node is away, and is nothing once that node has them.
#[test]
fn the_entries_a_node_lacks_are_counted_till_it_has_them() {
    let mut s = Three::new();
    let l = s.leader().unwrap();
    let away = ((l + 1) % 3) as u32;
    assert_eq!(s.nodes[l].behind(), 0);
    // (and the others are whom it asks for an entry that does not read)
    assert_eq!(s.nodes[l].peers_of().len(), 2);
    s.cut = vec![away];
    let log = LogId {
        stream: "s".into(),
        writer: "w".into(),
        epoch: 1,
    };
    let b = Batch::encode(&log, 0, &[(0, b"x")]).unwrap();
    // (by the clock that `expire` goes by, and a round too: the core's own)
    let now = s.nodes[l].mono;
    s.nodes[l].submit(Kind::Append, vec![], b, (), now);
    (0..3).for_each(|_| s.step());
    assert!(s.nodes[l].behind() > 0);
    // (a follower does not say)
    assert_eq!(s.nodes[(l + 2) % 3].behind(), 0);
    s.cut.clear();
    (0..20).for_each(|_| s.step());
    assert_eq!(s.nodes[l].behind(), 0);
}
