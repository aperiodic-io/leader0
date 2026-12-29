//! An operator's scrub (`Control::Scrub`). A thread reads from the disk all that this node has, and has the
//! loop ask the peers for what does not read, as for a read that comes upon it (`Core::restore`, the model
//! `CellMend`). It counts as put back once the disk has it again: an entry in a new record of the log
//! (`Wal::again`), a batch that a stream keeps where it was in its file (`Old::put`).
//!
//! ponytail: at the disk's full speed, and through the page cache, as today's node. Slower, once a
//! scrub is seen to hold up the appends.
use crate::op::{self, GROUP_HEAD, Kind};
use crate::read::Damaged;
use crate::seg::{self, Segs};
use crate::table::Rec;
use crate::wal::Store;
use anyhow::{Result, ensure};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::time::Duration;

/// So many entries are asked for at once: each may be of megabytes, and comes from every peer.
const AT_ONCE: usize = 16;
const LOOK: Duration = Duration::from_millis(10);
/// The most that an answer names.
const NAMED: usize = 20;

pub struct Scrub {
    pub dir: PathBuf,
    pub store: Store,
    pub segs: Segs,
    /// What was applied as it began: only that do peers answer for (rule `applied_only`).
    pub upto: u64,
    /// For how long the peers are asked for an entry; none: there are no peers.
    pub wait: Duration,
    pub stop: Arc<AtomicBool>,
}

/// An entry that does not read counts as one batch, whatever it held.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct Found {
    pub checked: u64,
    pub damaged: u64,
    pub restored: u64,
    pub errors: Vec<String>,
}

#[derive(Debug, PartialEq, Eq)]
enum Is {
    Back,
    /// Retention took it meanwhile, here or there.
    Gone,
    Waits,
}

impl Scrub {
    pub fn run(self, ask: &dyn Fn(Damaged)) -> Result<Found> {
        let (mut f, mut bad) = (Found::default(), vec![]);
        for idx in self.store.first()..=self.upto {
            self.goes_on()?;
            match self.store.on_disk(idx) {
                Ok(b) => f.checked += b.map_or(0, |b| batches(&b)),
                Err(_) => bad.push(Damaged(idx, vec![])),
            }
        }
        f.checked += bad.len() as u64;
        for i in self.segs.indexes() {
            self.goes_on()?;
            f.errors.extend(i.check().err().map(|e| format!("{e:#}")));
        }
        let (segs, store) = (self.segs.clone(), self.store.clone());
        self.restore(&mut f, &bad, ask, &|i| Ok(logged(&store, bad[i].0)))?;

        let Some(old) = segs.old() else {
            return Ok(f);
        };
        let (mut kept, mut bad) = (0, vec![]);
        old.each(|k, r| {
            self.goes_on()?;
            kept += 1;
            if old.batch(&r)?.is_none() {
                bad.push((k, r));
            }
            Ok(())
        })?;
        f.checked += kept;
        if bad.is_empty() {
            return Ok(f);
        }
        let names = seg::names(&self.dir, bad.iter().map(|b| b.0).collect())?;
        // (none has the name: nobody reads the stream any more)
        let bad: Vec<(&String, (Rec, u64))> = (bad.into_iter())
            .filter_map(|(k, r)| Some((names.get(&k)?, r)))
            .collect();
        let of: Vec<_> = (bad.iter())
            .map(|(name, (r, _))| Damaged(r.idx, vec![name.to_string()]))
            .collect();
        let same = || {
            ensure!(
                segs.old().is_some_and(|o| o.n == old.n),
                "what streams keep was written anew meanwhile: ask again"
            );
            Ok(())
        };
        self.restore(&mut f, &of, ask, &|i| {
            let (name, (r, at)) = &bad[i];
            same()?;
            let put = |b: bytes::Bytes| old.put(*at, &b).map(|()| Is::Back);
            mended(&segs, &store, name, r).map_or_else(Ok, put)
        })?;
        // (a seal under way may have read a batch as it was before it was put, and its file is next)
        same()?;
        ensure!(
            !segs.being_sealed(),
            "what streams keep is being written anew: ask again"
        );
        Ok(f)
    }

    fn goes_on(&self) -> Result<()> {
        ensure!(
            !self.stop.load(Relaxed),
            "this node stops, or starts over: ask again"
        );
        Ok(())
    }

    /// Has the peers asked for `of`, some at a time, till `is` says that each is back.
    fn restore(
        &self,
        f: &mut Found,
        of: &[Damaged],
        ask: &dyn Fn(Damaged),
        is: &dyn Fn(usize) -> Result<Is>,
    ) -> Result<()> {
        for from in (0..of.len()).step_by(AT_ONCE) {
            let mut left: Vec<usize> = (from..of.len().min(from + AT_ONCE)).collect();
            for n in 0..=self.wait.as_millis() / LOOK.as_millis() {
                self.goes_on()?;
                if n % 50 == 0 {
                    left.iter().for_each(|&i| ask(of[i].clone()));
                }
                std::thread::sleep(LOOK);
                let mut waits = vec![];
                for i in left {
                    match is(i)? {
                        Is::Back => (f.damaged, f.restored) = (f.damaged + 1, f.restored + 1),
                        Is::Gone => {}
                        Is::Waits => waits.push(i),
                    }
                }
                left = waits;
                if left.is_empty() {
                    break;
                }
            }
            f.damaged += left.len() as u64;
            for i in left {
                match f.errors.len() {
                    n if n < NAMED => f.errors.push(format!("{}: no peer gave it", of[i])),
                    NAMED => f.errors.push("and more".into()),
                    _ => {}
                }
            }
        }
        Ok(())
    }
}

/// How many batches entry `b` holds.
fn batches(b: &[u8]) -> u64 {
    let ops = op::ops(b, GROUP_HEAD).unwrap_or_default();
    ops.iter().filter(|o| o.kind == Kind::Append).count() as u64
}

/// Whether entry `idx` is on the disk again: retention may have taken it since it was looked at,
/// here or at the peers.
fn logged(store: &Store, idx: u64) -> Is {
    match store.on_disk(idx) {
        Ok(Some(_)) => Is::Back,
        Ok(None) => Is::Gone,
        Err(_) => Is::Waits,
    }
}

/// Batch `r` of `name`, which its stream keeps, as a peer gave it, or as the log has it still (one
/// that waited at a gap is in the log too, for as long as what showed it); or why there is none.
fn mended(segs: &Segs, store: &Store, name: &str, r: &Rec) -> Result<bytes::Bytes, Is> {
    match segs.mended(name, r) {
        Some(Some(b)) => Ok(b),
        // (the peer had it no more: retention took it)
        Some(None) => Err(Is::Gone),
        None => in_log(store, r).ok_or(Is::Waits),
    }
}

fn in_log(store: &Store, r: &Rec) -> Option<bytes::Bytes> {
    let (e, at) = (store.on_disk(r.idx).ok()??, r.off as usize);
    let b = e.get(at..at + r.len as usize).map(|b| e.slice_ref(b))?;
    (op::ident(&b) == r.ident).then_some(b)
}

#[cfg(test)]
mod model {
    use super::*;
    use crate::wal::Wal;
    use raft::prelude::ConfState;
    use std::cell::Cell;

    fn scrub_of(dir: &std::path::Path, looks: u32) -> Scrub {
        let cfg = leader0_storage::Config::new(dir.join("log"));
        let wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        Scrub {
            dir: dir.into(),
            store: wal.store.clone(),
            segs: Segs::default(),
            upto: 0,
            wait: looks * LOOK,
            stop: Arc::default(),
        }
    }

    fn entries(n: usize) -> Vec<Damaged> {
        (0..n as u64).map(|i| Damaged(i, vec![])).collect()
    }

    /// Why: a disk that lost much is not to make an answer of megabytes, and the answer is to say that
    /// it names not all.
    #[test]
    fn an_answer_names_so_many_and_says_that_there_are_more() {
        let dir = tempfile::tempdir().unwrap();
        let mut f = Found::default();
        let s = scrub_of(dir.path(), 0);
        s.restore(&mut f, &entries(NAMED + 2), &|_| {}, &|_| Ok(Is::Waits))
            .unwrap();
        assert_eq!((f.damaged, f.errors.len()), (NAMED as u64 + 2, NAMED + 1));
        assert_eq!(f.errors.last().unwrap(), "and more");
    }

    /// Why: a peer that was away is asked again, but not so often that all of them send an entry of
    /// megabytes at every look; and a node that stops does not wait for any of it.
    #[test]
    fn the_peers_are_asked_again_now_and_then_till_the_node_stops() {
        let dir = tempfile::tempdir().unwrap();
        let s = scrub_of(dir.path(), 100);
        let asked = Cell::new(0);
        let ask = |_: Damaged| asked.set(asked.get() + 1);
        s.restore(&mut Found::default(), &entries(1), &ask, &|_| Ok(Is::Waits))
            .unwrap();
        assert_eq!(asked.get(), 3);
        s.stop.store(true, Relaxed);
        let got = s.restore(&mut Found::default(), &entries(1), &ask, &|_| Ok(Is::Waits));
        assert!(got.is_err());
        assert_eq!(asked.get(), 3);
    }

    /// Why: one entry that no node has must not make the scrub give up on the next before their peers
    /// could answer, and call them lost too.
    #[test]
    fn what_comes_after_a_lost_entry_is_waited_for_as_long() {
        let dir = tempfile::tempdir().unwrap();
        let s = scrub_of(dir.path(), 20);
        let of = entries(AT_ONCE + 1);
        let looks = Cell::new(0);
        let mut f = Found::default();
        // the first set is lost everywhere; the one after it is answered at the third look
        s.restore(&mut f, &of, &|_| {}, &|i| {
            if i < AT_ONCE {
                return Ok(Is::Waits);
            }
            looks.set(looks.get() + 1);
            Ok(match looks.get() {
                3 => Is::Back,
                _ => Is::Waits,
            })
        })
        .unwrap();
        assert_eq!((f.damaged, f.restored), (AT_ONCE as u64 + 1, 1));
        // (and one that retention took meanwhile is neither put back nor lost)
        let mut f = Found::default();
        s.restore(&mut f, &entries(2), &|_| {}, &|_| Ok(Is::Gone))
            .unwrap();
        assert_eq!(f, Found::default());
    }

    /// Why: between the look that found an entry or a kept batch bad and its peers' answer,
    /// retention may take it, here or there: that is no loss, and not what was put back. A batch
    /// that waited at a gap is in the log too, as long as what showed it is: it is put back from
    /// there, the very batch.
    #[test]
    fn what_retention_took_meanwhile_is_gone_and_the_log_s_copy_is_back() {
        use crate::read::View;
        use crate::table::{Table, model_table::*};
        use bytes::Bytes;
        use raft::eraftpb::Entry;
        let dir = tempfile::tempdir().unwrap();
        let cfg = leader0_storage::Config::new(dir.path().join("log"));
        let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        let mut t = Table::new(1);
        let d = Do::Append {
            s: 0,
            w: 0,
            epoch: 1,
            first: 0,
            n: 1,
            salt: 0,
        };
        let b: Bytes = encode(&d, |_| 0, 1, &mut 0).into();
        let e = Entry {
            index: 1,
            term: 1,
            data: b.clone(),
            ..Entry::default()
        };
        wal.write(&[e], None, 0, false).unwrap();
        seg::apply(&mut t, 1, &b, &mut |_, _| {}, |_, _, _, _| {}).unwrap();
        let (store, segs) = (&wal.store, Segs::default());
        assert_eq!(logged(store, 1), Is::Back);
        assert_eq!(logged(store, 2), Is::Gone);
        let v = View::of(&t, "a", |l| (0, l.next)).unwrap();
        let r = v.records(&segs).unwrap().0[0];
        let batch = &b[r.off as usize..(r.off + r.len) as usize];
        assert_eq!(mended(&segs, store, "a", &r).as_deref(), Ok(batch));
        // (not one of another identity at its place, nor what is not in the log any more)
        let other = Rec {
            ident: r.ident ^ 1,
            ..r
        };
        assert_eq!(mended(&segs, store, "a", &other), Err(Is::Waits));
        let gone = Rec { idx: 2, ..r };
        assert_eq!(mended(&segs, store, "a", &gone), Err(Is::Waits));
        // (a peer that had it no more, or had it)
        segs.mend(1, vec!["a".into()], vec![]);
        assert_eq!(mended(&segs, store, "a", &r), Err(Is::Gone));
        segs.mend_whole(1, b.clone());
        assert_eq!(mended(&segs, store, "a", &r).as_deref(), Ok(batch));
    }
}
