//! Owned streams, a node's side (docs/SESSION-LOG.md B1/B2): the copy a node keeps of one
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

use anyhow::{Context, Result};
use redb::{ReadableDatabase, ReadableTable, TableDefinition};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Weak};

/// The version of a copy's record (`Copy::encode`).
const VERSION: u8 = 1;
const TABLE: TableDefinition<&str, &[u8]> = TableDefinition::new("owned");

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
}

pub use precog_wire::proto::Refused;

impl Copy {
    /// The epoch the copy ranks by when it is handed over: the epoch of the owner whose log
    /// it took, not that of its last entry's writer (model rule `stamp_epoch`, Raft's figure
    /// 8: an older owner's entries a newer one took and acknowledged must outrank a middle
    /// owner's left on a minority).
    pub fn rank(&self) -> u64 {
        self.log.last().map_or(0, |r| r.0)
    }

    /// The epoch of the owner log that holds sequence number `seq` on this copy's log.
    pub fn epoch_at(&self, seq: u64) -> Option<u64> {
        self.log.iter().rev().find(|r| r.1 <= seq).map(|r| r.0)
    }

    /// How far this copy holds its log without a gap, known to hold it to `from` (0, or
    /// what an earlier call gave for the same log): `next(epoch, seq)` is the end of the
    /// batch of that owner log that starts at `seq`, if the node holds one. A batch that would
    /// run past its run's end is not the log's (a loser's, cut by a later run).
    pub fn held(&self, from: u64, mut next: impl FnMut(u64, u64) -> Option<u64>) -> u64 {
        let mut seq = from;
        for (i, &(epoch, _)) in self.log.iter().enumerate() {
            let end = self.log.get(i + 1).map_or(u64::MAX, |r| r.1);
            while seq < end {
                match next(epoch, seq) {
                    Some(e) if e > seq && e <= end => seq = e,
                    _ => return seq,
                }
            }
        }
        seq
    }

    /// The copy as it is handed over (`promise`): nothing of it if it names a deleted log.
    fn live(&self, floor: u64) -> Copy {
        let log = match self.log.iter().any(|r| r.0 < floor) {
            true => vec![],
            false => self.log.clone(),
        };
        Copy { log, ..*self }
    }

    /// An owner of `epoch` taking over asks for this copy (the model's `Promise(o, n)`, of
    /// `Owner::takeover`): the node raises its fence to the epoch, and hands its copy over.
    /// Refused if the stream is deleted below the epoch (model rule `delete_refuses`), or if
    /// the node promised this epoch or a newer one (model rule `fence`).
    pub fn promise(&mut self, epoch: u64, floor: u64) -> Result<Copy, Refused> {
        if epoch < floor {
            return Err(Refused::Deleted(floor));
        }
        if epoch <= self.fence {
            return Err(Refused::Fenced(self.fence));
        }
        self.fence = epoch;
        Ok(self.live(floor))
    }

    /// The owner of `epoch` writes to this node with its log's runs (the model's `Adopt(o,
    /// n)`, of `Owner::append`). Refused if the epoch, or an entry of the log, is deleted
    /// (model rule `delete_refuses`: a deleted copy takes no log), or if the node is fenced
    /// at a newer epoch (model rule `fence`: a zombie owner stops at its next batch). Else the
    /// node takes the log in place of its own (model rule `truncate_losers`: what it held
    /// past and against it is no longer on it). True: the copy changed and is to be stored
    /// before the owner is answered.
    pub fn accept(&mut self, epoch: u64, log: &[(u64, u64)], floor: u64) -> Result<bool, Refused> {
        if !is_log(log) || log.last().is_none_or(|r| r.0 != epoch) {
            return Err(Refused::Malformed);
        }
        // (the owner's own epoch is the last run's)
        if log.iter().any(|r| r.0 < floor) {
            return Err(Refused::Deleted(floor));
        }
        if epoch < self.fence {
            return Err(Refused::Fenced(self.fence));
        }
        // (a log ending in `epoch`'s run is this one's only if the fence is `epoch` already)
        if self.log == log {
            return Ok(false);
        }
        self.fence = epoch;
        self.log = log.to_vec();
        Ok(true)
    }

    /// The copy's record: its version, the fence, the runs, and a CRC-32C of them.
    pub fn encode(&self) -> Vec<u8> {
        let mut v = vec![VERSION];
        v.extend_from_slice(&self.fence.to_le_bytes());
        v.extend_from_slice(&(self.log.len() as u32).to_le_bytes());
        for (e, s) in &self.log {
            v.extend_from_slice(&e.to_le_bytes());
            v.extend_from_slice(&s.to_le_bytes());
        }
        let c = crc(&v);
        v.extend_from_slice(&c.to_le_bytes());
        v
    }

    /// A record `encode` wrote, or None: another version, damaged, or not a log (`log`'s
    /// order, an epoch above the fence).
    pub fn decode(b: &[u8]) -> Option<Copy> {
        let (body, sum) = b.split_last_chunk::<4>()?;
        let (&version, rest) = body.split_first()?;
        if version != VERSION || crc(body) != u32::from_le_bytes(*sum) {
            return None;
        }
        let (fence, rest) = rest.split_first_chunk::<8>()?;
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
        };
        ((c.log.is_empty() || is_log(&c.log)) && c.rank() <= c.fence).then_some(c)
    }
}

/// Whether runs are a log: the first at sequence 0, of an owner (epoch 1 or more), and the
/// epochs and the first sequence numbers rising from run to run.
fn is_log(log: &[(u64, u64)]) -> bool {
    let rising = log.windows(2).all(|w| w[0].0 < w[1].0 && w[0].1 < w[1].1);
    log.first().is_some_and(|r| r.0 > 0 && r.1 == 0) && rising
}

/// The CRC-32C of a copy's record (under Kani any value: the crate's runs CPU instructions
/// Kani does not take, and what a CRC is does not matter to what `decode` accepts).
#[cfg(not(kani))]
fn crc(b: &[u8]) -> u32 {
    crc32c::crc32c(b)
}
#[cfg(kani)]
fn crc(_b: &[u8]) -> u32 {
    kani::any()
}

/// The node's copies of its owned streams, in `<dir>/owned.redb`: a change is on stable
/// storage before the owner is answered (an owner counts a promise or a log taken, and a
/// promise forgotten in a restart would let a zombie write again).
pub struct Copies {
    /// (None only while dropped)
    db: Option<Arc<redb::Database>>,
}

impl Drop for Copies {
    /// The last handle closes the database under the lock of the open ones (as the stream
    /// summaries' `Db` does): an open after it finds the file free, never still locked by a
    /// close on another thread (CI on #256: a node opened again right after its shutdown).
    fn drop(&mut self) {
        let _open = OPEN.lock();
        drop(self.db.take());
    }
}

/// The copies' databases open in this process, by path: a node opened again in the process
/// (a test's restart) shares the one a node still closing holds, as its stream summaries do.
static OPEN: parking_lot::Mutex<Vec<(PathBuf, Weak<redb::Database>)>> =
    parking_lot::Mutex::new(vec![]);

impl Copies {
    pub fn open(dir: &Path) -> Result<Copies> {
        let path = dir.join("owned.redb");
        let mut open = OPEN.lock();
        open.retain(|(_, d)| d.strong_count() > 0);
        if let Some(db) = open
            .iter()
            .find(|(p, _)| *p == path)
            .and_then(|(_, d)| d.upgrade())
        {
            return Ok(Copies { db: Some(db) });
        }
        let db = redb::Database::create(&path).with_context(|| format!("{}", path.display()))?;
        let db = Arc::new(db);
        open.push((path, Arc::downgrade(&db)));
        let tx = db.begin_write()?;
        tx.open_table(TABLE)?;
        tx.commit()?;
        // (the file's directory entry, durable before a promise is: Directory entries are durable)
        std::fs::File::open(dir)?.sync_all()?;
        Ok(Copies { db: Some(db) })
    }

    fn db(&self) -> &redb::Database {
        self.db.as_ref().expect("open until dropped")
    }

    /// The node's copy of the stream (an empty one if it has none). A record that does not
    /// decode is an error, never an empty copy: that would forget a fence.
    pub fn get(&self, stream: &str) -> Result<Copy> {
        let tx = self.db().begin_read()?;
        read(stream, tx.open_table(TABLE)?.get(stream)?)
    }

    /// `f` of the stream's copy, in one write of the database (redb takes one at a time), and
    /// the copy stored before this returns if `f` says it changed.
    fn update<T>(
        &self,
        stream: &str,
        f: impl FnOnce(&mut Copy) -> Result<T, Refused>,
        changed: impl Fn(&T) -> bool,
    ) -> Result<Result<(T, Copy), Refused>> {
        let tx = self.db().begin_write()?;
        let mut t = tx.open_table(TABLE)?;
        let mut c = read(stream, t.get(stream)?)?;
        let r = f(&mut c);
        if r.as_ref().is_ok_and(&changed) {
            t.insert(stream, c.encode().as_slice())?;
            drop(t);
            tx.commit()?;
        }
        Ok(r.map(|x| (x, c)))
    }

    /// `Copy::promise` of the stream's copy, stored before it returns: the copy handed over.
    pub fn promise(&self, stream: &str, epoch: u64, floor: u64) -> Result<Result<Copy, Refused>> {
        Ok(self
            .update(stream, |c| c.promise(epoch, floor), |_| true)?
            .map(|r| r.0))
    }

    /// `Copy::accept` of the stream's copy, stored before it returns if it changed: the copy.
    pub fn accept(
        &self,
        stream: &str,
        epoch: u64,
        log: &[(u64, u64)],
        floor: u64,
    ) -> Result<Result<Copy, Refused>> {
        Ok(self
            .update(stream, |c| c.accept(epoch, log, floor), |&ch| ch)?
            .map(|r| r.1))
    }
}

fn read(stream: &str, v: Option<redb::AccessGuard<'_, &[u8]>>) -> Result<Copy> {
    let Some(v) = v else {
        return Ok(Copy::default());
    };
    Copy::decode(v.value()).with_context(|| {
        format!("owned stream {stream:?}: its copy's record is damaged or of an unknown version")
    })
}

#[cfg(test)]
mod props_owned {
    use super::*;
    use proptest::prelude::*;

    fn copy() -> impl Strategy<Value = Copy> {
        (prop::collection::vec((1u64..4, 1u64..4), 0..5), 0u64..3).prop_map(|(steps, slack)| {
            let (mut e, mut s, mut log) = (0, 0, vec![]);
            for (i, (de, ds)) in steps.into_iter().enumerate() {
                e += de;
                log.push((e, if i == 0 { 0 } else { s }));
                s += ds;
            }
            Copy {
                fence: e + slack,
                log,
            }
        })
    }

    proptest! {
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
    }

    /// Why: a record whose count of runs is not its length's, whatever its CRC, is not one
    /// `encode` wrote: read as it parses, it would put runs on the copy that were never there,
    /// or drop some. Its count off by one either way, with a CRC that checks, reads as nothing.
    #[test]
    fn a_record_whose_count_is_not_its_length_is_refused() {
        let b = Copy {
            fence: 3,
            log: vec![(1, 0), (3, 2)],
        }
        .encode();
        for n in [1u32, 3, u32::MAX] {
            let mut d = b.clone();
            d[9..13].copy_from_slice(&n.to_le_bytes());
            let at = d.len() - 4;
            let sum = crc(&d[..at]);
            d[at..].copy_from_slice(&sum.to_le_bytes());
            assert_eq!(Copy::decode(&d), None, "count {n}");
        }
    }

    /// Why: an owner counts the promise and the log a node took; a restart must not hand
    /// a zombie a fence it already passed, nor a node forget the log it took.
    #[test]
    fn a_promise_and_a_log_taken_survive_a_reopen() {
        let dir = tempfile::tempdir().unwrap();
        {
            let c = Copies::open(dir.path()).unwrap();
            assert_eq!(
                c.promise("s", 3, 0).unwrap(),
                Ok(Copy {
                    fence: 3,
                    log: vec![]
                })
            );
            assert_eq!(
                c.accept("s", 3, &[(1, 0), (3, 2)], 0)
                    .unwrap()
                    .map(|c| c.log),
                Ok(vec![(1, 0), (3, 2)])
            );
        }
        let c = Copies::open(dir.path()).unwrap();
        // (a node opened again while the last one still closes shares its database)
        let again = Copies::open(dir.path()).unwrap();
        assert!(Arc::ptr_eq(
            c.db.as_ref().unwrap(),
            again.db.as_ref().unwrap()
        ));
        assert_eq!(
            c.get("s").unwrap(),
            Copy {
                fence: 3,
                log: vec![(1, 0), (3, 2)]
            }
        );
        assert_eq!(c.promise("s", 3, 0).unwrap(), Err(Refused::Fenced(3)));
        assert_eq!(
            c.accept("s", 2, &[(2, 0)], 0).unwrap(),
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
    #[test]
    fn a_newer_owner_carries_nothing_of_a_deleted_stream() {
        let mut c = Copy {
            fence: 2,
            log: vec![(1, 0), (2, 3)],
        };
        assert_eq!(
            c.promise(6, 5),
            Ok(Copy {
                fence: 6,
                log: vec![]
            })
        );
        assert_eq!(c.accept(6, &[(1, 0), (6, 2)], 5), Err(Refused::Deleted(5)));
        assert_eq!(c.accept(6, &[(1, 0), (6, 1)], 5), Err(Refused::Deleted(5)));
        assert_eq!(c.accept(6, &[(6, 0)], 5), Ok(true));
        assert_eq!(c.accept(6, &[(6, 0)], 5), Ok(false));
        assert_eq!(c.log, vec![(6, 0)]);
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
            }
            .encode();
            let fine = log.is_empty() || log == [(5, 0)];
            assert_eq!(Copy::decode(&b).is_none(), !fine, "{log:?}");
        }
        let b = Copy {
            fence: 1,
            log: vec![(2, 0)],
        }
        .encode();
        assert_eq!(Copy::decode(&b), None, "a rank above the fence");
        let dir = tempfile::tempdir().unwrap();
        let c = Copies::open(dir.path()).unwrap();
        c.promise("s", 6, 5).unwrap().unwrap();
        assert_eq!(
            c.accept("s", 6, &[(1, 0), (6, 1)], 5).unwrap(),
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

    /// Why: a node shut down and opened again in the process (a test's restart, CI on #256)
    /// opens `owned.redb` while the last handle of the old node may be closing on another
    /// thread: the open must share it or find it closed, never find the file still locked.
    #[test]
    fn an_open_while_the_last_handle_closes_finds_the_database() {
        let dir = tempfile::tempdir().unwrap();
        for i in 0..300 {
            let old = Copies::open(dir.path()).unwrap();
            old.promise(&format!("s{i}"), 1, 0).unwrap().unwrap();
            let closing = std::thread::spawn(move || drop(old));
            let again = Copies::open(dir.path());
            closing.join().unwrap();
            again.unwrap();
        }
    }

    /// Why: a damaged record read as an empty copy would forget the node's fence.
    #[test]
    fn a_damaged_record_is_an_error_not_an_empty_copy() {
        let dir = tempfile::tempdir().unwrap();
        let c = Copies::open(dir.path()).unwrap();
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
/// and the model's invariants hold.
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
        fence: u64,
        deleted: bool,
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
    /// (owner epoch, sequence number), one sequence number each.
    #[derive(Clone, Default, Debug)]
    struct Node {
        copy: Copy,
        floor: u64,
        batches: BTreeSet<(u64, u64)>,
    }

    impl Node {
        fn held(&self) -> u64 {
            let b = &self.batches;
            let h = self
                .copy
                .held(0, |e, s| b.contains(&(e, s)).then_some(s + 1));
            // (from anywhere it holds, the same: `Node::held_copy` starts from where it last was)
            for k in 0..h {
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
    }

    #[derive(Clone, Copy, Debug)]
    enum Step {
        Promise(usize, usize),
        Own(usize),
        Append(usize),
        Adopt(usize, usize),
        Delete(usize),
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
                        if !c.deleted
                            && c.fence <= e
                            && !(w.adopted[n] == w.len && c.log_epoch == e)
                        {
                            v.push(Step::Adopt(o, n));
                        }
                    }
                }
            }
            for n in 0..NODES {
                if !self.deleted[n] {
                    v.push(Step::Delete(n));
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
                    if (c.log_epoch, c.len) > (w.rank, w.len) {
                        (w.log, w.len, w.rank) = (c.log, c.len, c.log_epoch);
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
                    if (held.copy.rank(), held.held() as usize) > (w.rank, w.len) {
                        let ent = held.entries();
                        w.log[..ent.len()].copy_from_slice(&ent);
                        (w.len, w.rank) = (ent.len(), held.copy.rank());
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
                Step::Adopt(o, n) => {
                    let (e, w) = (o as u64 + 1, self.owners[o]);
                    let d = &mut self.copies[n];
                    (d.log, d.len, d.log_epoch) = (w.log, w.len, e);
                    d.fence = d.fence.max(e);
                    self.owners[o].adopted[n] = w.len;
                    // the code: the owner hands its runs over, then each batch the node lacks
                    let cw = self.code[o];
                    let node = &mut self.nodes[n];
                    node.copy
                        .accept(e, &runs(&cw.log[..cw.len], e), node.floor)
                        .map_err(|r| format!("{s:?} refused: {r:?}"))?;
                    for k in node.held() as usize..cw.len {
                        node.batches.insert((cw.log[k], k as u64));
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
        let mut s = State::default();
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

    /// `Copy::decode` never panics, and accepts only a record of its version and length whose
    /// runs are a log (from 0, of an owner, rising) ranked no higher than its fence: two runs
    /// at most, so that the order between runs is reached.
    #[kani::proof]
    #[kani::unwind(4)]
    fn decode_accepts_only_its_format() {
        let b: [u8; 17 + 2 * 16] = kani::any();
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        if let Some(c) = Copy::decode(&b[..n]) {
            assert!(b[0] == VERSION && n == 17 + 16 * c.log.len());
            assert!(c.rank() <= c.fence);
            if let Some(&(e, s)) = c.log.first() {
                assert!(e > 0 && s == 0);
            }
            if c.log.len() == 2 {
                assert!(c.log[0].0 < c.log[1].0 && c.log[0].1 < c.log[1].1);
            }
        }
    }
}
