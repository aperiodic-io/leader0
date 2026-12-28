//! One node's files, for another whose disk lacks them: its snapshot, its indexes, then its log's
//! entries as they are, which the taker writes to a log of its own. No table is rebuilt but the
//! part past the snapshot.
use crate::core::LOG;
use crate::peer::{Peer, Said};
use crate::seg::{self, Get, put_bytes};
use crate::wal::{PLACES, Store, Wal};
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use raft::eraftpb::{ConfState, HardState};
use std::collections::BTreeMap;
use std::fs::File;
use std::io::{Read, Write};
use std::path::Path;

const FILE: u8 = 1;
const ENTRY: u8 = 2;
/// Says what files the copy is of, so that one with a part lost is none. 3 was `END` without that.
const END: u8 = 4;
/// A part is no longer than this (a file goes in several).
const PART: usize = 32 << 20;

fn put(w: &mut dyn Write, kind: u8, parts: &[&[u8]]) -> Result<()> {
    let n: usize = parts.iter().map(|p| p.len()).sum();
    let crc = parts.iter().fold(0, |c, p| crc32c::crc32c_append(c, p));
    let mut h = vec![kind];
    [n as u32, crc]
        .iter()
        .for_each(|x| h.extend(x.to_le_bytes()));
    w.write_all(&h)?;
    parts.iter().try_for_each(|p| w.write_all(p))?;
    Ok(())
}

fn get(r: &mut dyn Read) -> Result<(u8, Bytes)> {
    let mut h = [0; 9];
    r.read_exact(&mut h).context("a copy cut short")?;
    let mut g = Get(&h);
    let (kind, n, crc) = (g.u8()?, g.u32()? as usize, g.u32()?);
    ensure!(n <= PART + 1024, "a copy's part of {n} bytes");
    let mut b = vec![];
    r.take(n as u64).read_to_end(&mut b)?;
    ensure!(
        b.len() == n && crc32c::crc32c(&b) == crc,
        "a copy damaged on its way"
    );
    Ok((kind, b.into()))
}

/// The node on `dir`, whose table has applied entry `upto`: all it holds, to `w`. An entry that
/// retention takes meanwhile is an error, and the taker asks again.
pub fn send(dir: &Path, store: &Store, upto: u64, cell: &Said, w: &mut dyn Write) -> Result<()> {
    let (mut files, mut from) = (vec![], 1);
    if let Some(&n) = seg::list(dir, "snap")?.last() {
        let (oldest, h) = seg::oldest(&seg::name(dir, "snap", n))?;
        from = oldest.max(1);
        // (sealed since `upto` was: a log that ends before its snapshot is none)
        ensure!(
            h.upto <= upto,
            "a newer snapshot came as this one was copied"
        );
        files.push((
            format!("snap-{n:08}"),
            File::open(seg::name(dir, "snap", n))?,
        ));
        if h.old > 0 {
            let f = File::open(seg::name(dir, "old", h.old))?;
            files.push((format!("old-{:08}", h.old), f));
        }
        for i in seg::list(dir, "idx")?.into_iter().filter(|&i| i <= n) {
            // (gone since it was listed: retention's, and its entries with it)
            match File::open(seg::name(dir, "idx", i)) {
                Ok(f) => files.push((format!("idx-{i:08}"), f)),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
    }
    // (sealed again meanwhile, retention may have taken files that the snapshot still counts on:
    // rule `sender_newest`)
    let newest = seg::list(dir, "snap")?
        .last()
        .map(|n| format!("snap-{n:08}"));
    ensure!(
        newest.as_ref() == files.first().map(|f| &f.0),
        "a newer snapshot came as this one was copied"
    );
    // each file's length and CRC-32C, as sent
    let mut of = BTreeMap::new();
    for (name, mut f) in files {
        let (mut len, mut crc) = (0, 0);
        loop {
            let mut b = vec![];
            (&mut f).take(4 << 20).read_to_end(&mut b)?;
            let mut h = vec![];
            put_bytes(&mut h, name.as_bytes());
            put(w, FILE, &[&h, &b])?;
            (len, crc) = (len + b.len() as u64, crc32c::crc32c_append(crc, &b));
            if b.len() < 4 << 20 {
                break;
            }
        }
        of.insert(name, (len, crc));
    }
    // (from where the snapshot sent counts on them, not from what is left by now: `no_holes`)
    for idx in from..=upto {
        let e = store.whole(idx)?;
        let e = e.with_context(|| format!("entry {idx} went as it was copied"))?;
        let parts = Peer::Have(e).encode();
        let parts: Vec<&[u8]> = parts.iter().map(|p| &p[..]).collect();
        put(w, ENTRY, &parts)?;
    }
    let end = serde_json::to_vec(&(upto, &cell.formed, &cell.line, &of))?;
    put(w, END, &[&end])?;
    w.flush()?;
    Ok(())
}

/// Whether a copy may write a file of this name: a snapshot's, an index's or that of what
/// streams keep, and no path.
fn a_copy_s(name: &[u8]) -> bool {
    // (as `seg::name` writes it: eight digits, or more with no zero before them)
    let digit = |n: u32, c: &u8| {
        let d = c.is_ascii_digit().then(|| u32::from(c - b'0'))?;
        n.checked_mul(10)?.checked_add(d)
    };
    [&b"snap-"[..], b"idx-", b"old-"].iter().any(|k| {
        name.strip_prefix(*k).is_some_and(|n| {
            (n.len() == 8 || (n.len() > 8 && n[0] != b'0')) && n.iter().try_fold(0, digit).is_some()
        })
    })
}

/// Takes what `send` sent to `dir`'s `new`, whole and on disk, for the node's next start
/// (`take`). `hard`: its vote so far, which stays its own. `disk`: its `cell.json`, given the
/// members the cell was formed of. `mine`: its log's last entry (`Core::newest`).
pub fn receive(
    r: &mut dyn Read,
    dir: &Path,
    log: &leader0_storage::Config,
    hard: &HardState,
    mine: (u64, u64),
    disk: impl FnOnce(Vec<u64>, Vec<u64>) -> Vec<u8>,
    room: &dyn Fn(u64) -> bool,
) -> Result<u64> {
    let got = write(r, dir, log, hard, mine, disk, room);
    if got.is_err() {
        // (a disk with no room for it is not to be left full of half of it)
        let _ = std::fs::remove_dir_all(dir.join("copy"));
    }
    got
}

/// `room` says whether so many more bytes may be written: this node's own files are there till all
/// of the copy is, and what they are still to be written needs its part of the disk.
fn write(
    r: &mut dyn Read,
    dir: &Path,
    log: &leader0_storage::Config,
    hard: &HardState,
    mine: (u64, u64),
    disk: impl FnOnce(Vec<u64>, Vec<u64>) -> Vec<u8>,
    room: &dyn Fn(u64) -> bool,
) -> Result<u64> {
    let fits = |n: usize| {
        // (twice: the log's indexes. Then the segment it begins, and the manifest)
        let more = 2 * n as u64 + log.segment_size + (256 << 10);
        ensure!(
            room(more),
            "no room for a copy of a peer's files beside this node's own"
        );
        Ok(())
    };
    fits(0)?;
    let to = dir.join("copy");
    if to.exists() {
        std::fs::remove_dir_all(&to)?;
    }
    std::fs::create_dir_all(&to)?;
    let mut cfg = log.clone();
    cfg.dir = to.join(LOG);
    cfg.spares = 0;
    let mut wal = Wal::open(cfg, ConfState::default(), (0, 0))?;
    let (mut group, mut bytes) = (vec![], 0);
    // the entry that comes next: from the first that the snapshot sent counts on, one by one
    let mut next = None;
    // (terms are within what `core::sound` takes, and a log's terms never go back)
    let (far, mut term) = (hard.term.saturating_add(crate::core::TERMS), 0);
    let mut got = BTreeMap::<String, (u64, u32)>::new();
    let (upto, formed, line, of): (u64, Vec<u64>, Vec<u64>, BTreeMap<_, _>) = loop {
        let (kind, b) = get(r)?;
        match kind {
            FILE => {
                let mut g = Get(&b);
                let name = std::str::from_utf8(g.bytes()?)?;
                ensure!(a_copy_s(name.as_bytes()), "a copy of a file {name:?}");
                fits(g.0.len())?;
                let mut f = File::options()
                    .create(true)
                    .append(true)
                    .open(to.join(name))?;
                f.write_all(g.0)?;
                f.sync_data()?;
                let (len, crc) = got.entry(name.into()).or_default();
                (*len, *crc) = (*len + g.0.len() as u64, crc32c::crc32c_append(*crc, g.0));
            }
            ENTRY => {
                let Peer::Have(e) = Peer::decode(&b)? else {
                    anyhow::bail!("a copy's entry is none");
                };
                let want = match next {
                    Some(n) => n,
                    None => match seg::list(&to, "snap")?.last() {
                        Some(&n) => seg::oldest(&seg::name(&to, "snap", n))?.0.max(1),
                        None => 1,
                    },
                };
                ensure!(
                    e.index == want,
                    "a copy has entry {} where {want} is due",
                    e.index
                );
                ensure!(want < PLACES, "a copy has an entry at place {want}");
                ensure!(
                    (term..=far).contains(&e.term),
                    "a copy has entry {want} of term {} after term {term}, past {far} or before",
                    e.term
                );
                term = e.term;
                next = Some(want + 1);
                bytes += e.data.len();
                group.push(e);
                if bytes > 4 << 20 {
                    fits(bytes)?;
                    wal.write(&group, None, 0, false)?;
                    (group, bytes) = (vec![], 0);
                }
            }
            END => break serde_json::from_slice(&b)?,
            3 => anyhow::bail!(
                "a copy of a release before this one, whose format this node does not take: \
                 copy from a node of this release"
            ),
            k => anyhow::bail!("a copy's part of an unknown kind {k}"),
        }
    };
    ensure!(got == of, "a copy lacks a part of its files");
    whole(&to)?;
    ensure!(
        group.last().map_or(wal.store.last(), |e| e.index) == upto,
        "a copy lacks its end"
    );
    let last = group
        .last()
        .map(|e| e.term)
        .or(wal.store.term_of(upto))
        .unwrap_or(0);
    // (rule `newer_only`: it said that it has those entries, and a write may be acknowledged by that)
    ensure!(
        (last, upto) >= mine,
        "a copy ends at entry {upto} of term {last}, and this node's log at {} of term {}",
        mine.1,
        mine.0
    );
    ensure!(last <= far, "a copy ends in term {last}, past {far}");
    // (its vote stands in a term it voted in; in a later one it has none yet)
    let mut h = hard.clone();
    if last > h.term {
        (h.term, h.vote) = (last, 0);
    }
    h.commit = upto;
    fits(bytes)?;
    // (its vote always: the peer may have dropped every entry, and a log of nothing is a lost one)
    wal.write(&group, Some(&h), upto, true)?;
    drop(wal);
    std::fs::write(to.join("cell.json"), disk(formed, line))?;
    File::open(to.join("cell.json"))?.sync_all()?;
    File::open(&to)?.sync_all()?;
    std::fs::rename(&to, dir.join("new"))?;
    File::open(dir)?.sync_all()?;
    Ok(upto)
}

/// Whether the files a copy brought open as a node's: its snapshot, and what that counts on.
fn whole(to: &Path) -> Result<()> {
    if let Some(&n) = seg::list(to, "snap")?.last() {
        let (h, _) = seg::load(&seg::name(to, "snap", n))?;
        if h.old > 0 {
            crate::old::Old::open(to, h.old)?;
        }
    }
    for n in seg::list(to, "idx")? {
        seg::Index::open(&seg::name(to, "idx", n))?;
    }
    Ok(())
}

/// Puts a copy that `receive` finished in the place of what the disk held. Each step may be
/// done again after a crash: `new` stays until all of the old is gone, `move` until it is empty.
pub fn take(dir: &Path) -> Result<()> {
    let (new, mv) = (dir.join("new"), dir.join("move"));
    let sync = || File::open(dir).and_then(|f| f.sync_all());
    if dir.join("copy").exists() {
        std::fs::remove_dir_all(dir.join("copy"))?; // (one a crash cut short)
    }
    if new.exists() {
        if dir.join(LOG).exists() {
            std::fs::remove_dir_all(dir.join(LOG))?;
        }
        for kind in ["idx", "old", "snap"] {
            for n in seg::list(dir, kind)? {
                std::fs::remove_file(seg::name(dir, kind, n))?;
            }
        }
        sync()?;
        std::fs::rename(&new, &mv)?;
        sync()?;
    }
    if mv.exists() {
        for e in std::fs::read_dir(&mv)? {
            let e = e?;
            let to = dir.join(e.file_name());
            std::fs::rename(e.path(), &to).with_context(|| {
                format!(
                    "corrupt: the copy of a peer's files in {} cannot go where {} is: empty the \
                     data directory for the node to join as a new disk",
                    mv.display(),
                    to.display()
                )
            })?;
        }
        sync()?;
        std::fs::remove_dir(&mv)?;
    }
    Ok(())
}

#[cfg(test)]
mod model {
    use super::*;
    use raft::eraftpb::{Entry, EntryType};

    /// Does `then` once the first bytes are out.
    struct Meanwhile<F: FnMut()>(Vec<u8>, F);
    impl<F: FnMut()> Write for Meanwhile<F> {
        fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
            if self.0.is_empty() {
                (self.1)();
            }
            self.0.extend(b);
            Ok(b.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Why: a node may seal between saying how far its copy goes and sending it. The taker would have
    /// a table that is ahead of its log, and not start.
    #[test]
    fn a_copy_that_ends_before_its_snapshot_is_none() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = leader0_storage::Config::new(dir.path().join(LOG));
        let mut wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        for index in 1..=40 {
            let e = Entry {
                index,
                term: 1,
                entry_type: EntryType::EntryConfChange,
                data: vec![1; 100].into(),
                ..Entry::default()
            };
            wal.write(&[e], None, 0, false).unwrap();
        }
        let h = seg::SnapHead {
            seg: 1,
            upto: 40,
            term: 1,
            ..Default::default()
        };
        seg::seal(dir.path(), (&wal.store, &seg::Segs::default()), &h, &|_| {
            true
        })
        .unwrap();
        let send = |upto| send(dir.path(), &wal.store, upto, &Said::default(), &mut vec![]);
        assert!(send(39).is_err());
        send(40).unwrap();
        // nor one without a file that does not open, but for one that is gone
        let idx = seg::name(dir.path(), "idx", 1);
        std::fs::remove_file(&idx).unwrap();
        send(40).unwrap();
        std::os::unix::fs::symlink(&idx, &idx).unwrap();
        assert!(send(40).is_err());
    }

    /// Why: a node that seals as its files are opened may have dropped some of them by then, and a
    /// file that is gone is left out as retention's (rule `sender_newest`).
    #[test]
    fn a_copy_of_files_that_a_newer_snapshot_replaced_is_none() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = leader0_storage::Config::new(dir.path().join(LOG));
        let wal = Wal::open(cfg, ConfState::default(), (0, 0)).unwrap();
        let mut h = seg::SnapHead::default();
        let mut seal = |n| {
            h.seg = n;
            let of = (&wal.store, &seg::Segs::default());
            seg::seal(dir.path(), of, &h, &|_| true).unwrap();
        };
        seal(1);
        seal(2);
        // (it waits as it opens each of these, until the other end is)
        let idx = [1, 2].map(|i| seg::name(dir.path(), "idx", i));
        for p in &idx {
            std::fs::remove_file(p).unwrap();
            let made = std::process::Command::new("mkfifo").arg(p).status();
            assert!(made.unwrap().success());
        }
        let sent = std::thread::scope(|t| {
            let send = || send(dir.path(), &wal.store, 0, &Said::default(), &mut vec![]);
            let sent = t.spawn(send);
            let other_end = |p| File::options().write(true).open(p).unwrap();
            // (it has chosen its snapshot, and is at the second)
            let first = other_end(&idx[0]);
            seal(3);
            drop((first, other_end(&idx[1])));
            sent.join().unwrap()
        });
        let e = sent.unwrap_err().to_string();
        assert!(e.contains("a newer snapshot"), "{e}");
    }

    /// Why: a sender that seals and drops while its copy is on its way must cut the copy short,
    /// or the taker's table counts on entries that nobody sent it (rules `sender_newest` and
    /// `no_holes` of the Files model).
    #[test]
    fn a_copy_that_retention_overtakes_is_cut_short() {
        for drops in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let cfg = |at: &Path| leader0_storage::Config {
                segment_size: 1 << 20,
                spares: 0,
                ..leader0_storage::Config::new(at.join(LOG))
            };
            let mut wal = Wal::open(cfg(dir.path()), ConfState::default(), (0, 0)).unwrap();
            for index in 1..=40 {
                let e = Entry {
                    index,
                    term: 1,
                    // (one that the table does not look into)
                    entry_type: EntryType::EntryConfChange,
                    data: vec![1; 100_000].into(),
                    ..Entry::default()
                };
                wal.write(&[e], None, 0, false).unwrap();
            }
            let store = wal.store.clone();
            let h = seg::SnapHead {
                seg: 1,
                upto: 40,
                term: 1,
                ..Default::default()
            };
            seg::seal(dir.path(), (&store, &seg::Segs::default()), &h, &|_| true).unwrap();
            let mut w = Meanwhile(vec![], || {
                if drops {
                    wal.drop_to(30).unwrap();
                }
            });
            let sent = send(dir.path(), &store, 40, &Said::default(), &mut w);
            assert_eq!(sent.is_ok(), !drops, "{sent:?}");
            if !drops {
                let to = tempfile::tempdir().unwrap();
                let hard = HardState::default();
                let copy = |room: &dyn Fn(u64) -> bool| {
                    let (b, to) = (&mut &w.0[..], to.path());
                    receive(b, to, &cfg(to), &hard, (0, 0), |_, _| vec![], room)
                };
                // (one that meets the disk's end leaves nothing of itself, wherever it does)
                for left in 0..3 {
                    let asked = std::cell::Cell::new(0);
                    let room = |_| asked.replace(asked.get() + 1) < left;
                    assert!(copy(&room).unwrap_err().to_string().contains("room"));
                    assert!(!to.path().join("copy").exists());
                }
                // (one that a crash cut short is there still)
                std::fs::create_dir(to.path().join("copy")).unwrap();
                assert_eq!(copy(&|_| true).unwrap(), 40);
                // nor is one taken with a part that no release sends
                for (kind, part) in [
                    (9, vec![]),
                    (ENTRY, Peer::Ops(0, 0, Bytes::new()).encode().concat()),
                ] {
                    let mut b = vec![];
                    put(&mut b, kind, &[&part]).unwrap();
                    let (to, hard) = (to.path(), HardState::default());
                    let got = receive(
                        &mut &b[..],
                        to,
                        &cfg(to),
                        &hard,
                        (0, 0),
                        |_, _| vec![],
                        &|_| true,
                    );
                    let e = got.unwrap_err().to_string();
                    assert!(
                        e.contains("unknown kind") || e.contains("entry is none"),
                        "{e}"
                    );
                }
            }
        }
    }

    proptest::proptest! {
        /// Why: a copy comes off the network and becomes the node's disk. Cut short anywhere it
        /// is refused; with a bit flipped it is refused, or (a part's kind is under no checksum)
        /// the node it makes opens with the same log.
        #[test]
        fn a_damaged_copy_is_refused(at in proptest::prelude::any::<proptest::sample::Index>(), bit in 0u8..8) {
            let dir = tempfile::tempdir().unwrap();
            let cfg = |at: &Path| leader0_storage::Config {
                segment_size: 1 << 20,
                spares: 0,
                ..leader0_storage::Config::new(at.join(LOG))
            };
            let mut wal = Wal::open(cfg(dir.path()), ConfState::default(), (0, 0)).unwrap();
            for index in 1..=4 {
                let data = 7u64.to_le_bytes().to_vec().into();
                wal.write(&[Entry { index, term: 1, data, ..Entry::default() }], None, 0, false).unwrap();
            }
            let h = seg::SnapHead { seg: 1, upto: 3, term: 1, ..Default::default() };
            seg::seal(dir.path(), (&wal.store, &seg::Segs::default()), &h, &|_| true).unwrap();
            let mut w = vec![];
            send(dir.path(), &wal.store, 4, &Said::default(), &mut w).unwrap();
            let take_in = |b: &[u8]| {
                let to = tempfile::tempdir().unwrap();
                let hard = HardState::default();
                let got = receive(&mut &b[..], to.path(), &cfg(to.path()), &hard, (0, 0), |_, _| vec![], &|_| true);
                got.and_then(|upto| {
                    take(to.path())?;
                    let wal = Wal::open(cfg(to.path()), ConfState::default(), (0, 0))?;
                    let all = (1..=upto).map(|i| wal.store.whole(i)).collect::<Result<Vec<_>>>()?;
                    let files = ["snap-00000001", "idx-00000001"].map(|f| std::fs::read(to.path().join(f)).ok());
                    Ok((all, files))
                })
            };
            let whole = take_in(&w).unwrap();
            let i = at.index(w.len());
            proptest::prop_assert!(take_in(&w[..i]).is_err(), "cut at {}", i);
            w[i] ^= 1 << bit;
            if let Ok(got) = take_in(&w) {
                proptest::prop_assert_eq!(got, whole, "byte {}", i);
            }
        }
    }

    /// The parts of a copy, each whole.
    fn parts(mut w: &[u8]) -> Vec<&[u8]> {
        let mut all = vec![];
        while !w.is_empty() {
            let (p, rest) =
                w.split_at(9 + u32::from_le_bytes(w[1..5].try_into().unwrap()) as usize);
            all.push(p);
            w = rest;
        }
        all
    }

    /// Why: a part that never came, or came twice, is a disk without an index or with a
    /// snapshot that never opens: acknowledged batches gone, or a node that never starts.
    #[test]
    fn a_copy_with_a_file_part_left_out_or_twice_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = |at: &Path| leader0_storage::Config {
            segment_size: 1 << 20,
            spares: 0,
            ..leader0_storage::Config::new(at.join(LOG))
        };
        let mut wal = Wal::open(cfg(dir.path()), ConfState::default(), (0, 0)).unwrap();
        let data: Bytes = 7u64.to_le_bytes().to_vec().into();
        let e = Entry {
            index: 1,
            term: 1,
            data,
            ..Entry::default()
        };
        wal.write(&[e], None, 0, false).unwrap();
        let h = seg::SnapHead {
            seg: 1,
            upto: 1,
            term: 1,
            ..Default::default()
        };
        seg::seal(dir.path(), (&wal.store, &seg::Segs::default()), &h, &|_| {
            true
        })
        .unwrap();
        let mut w = vec![];
        send(dir.path(), &wal.store, 1, &Said::default(), &mut w).unwrap();
        let take_in = |parts: &[&[u8]]| {
            let to = tempfile::tempdir().unwrap();
            let b = parts.concat();
            let hard = HardState::default();
            receive(
                &mut &b[..],
                to.path(),
                &cfg(to.path()),
                &hard,
                (0, 0),
                |_, _| vec![],
                &|_| true,
            )
        };
        let all = parts(&w);
        take_in(&all).unwrap();
        let files: Vec<_> = (0..all.len()).filter(|&i| all[i][0] == FILE).collect();
        assert_eq!(files.len(), 2, "a snapshot and an index");
        for i in files {
            let mut left = all.clone();
            left.remove(i);
            assert!(take_in(&left).is_err(), "without part {i}");
            let mut twice = all.clone();
            twice.insert(i, all[i]);
            assert!(take_in(&twice).is_err(), "part {i} twice");
        }
        // (an END that does not say what files it follows is a node's of before)
        let mut old = vec![];
        let end = serde_json::to_vec(&(1u64, [0u64; 0], [0u64; 0])).unwrap();
        put(&mut old, 3, &[&end]).unwrap();
        let mut before = all.clone();
        *before.last_mut().unwrap() = &old;
        let no = take_in(&before).unwrap_err().to_string();
        assert!(no.contains("a release before this one"), "{no}");
    }

    /// Why: a copy whose log is at a place that no log has makes a node that never starts, its
    /// old files gone.
    #[test]
    fn a_copy_at_no_place_a_log_has_is_refused() {
        // a snapshot that counts on the log from `oldest`, and that entry; `kept`: it names a
        // file of what streams keep, which does not open
        for (oldest, kept, whole) in [(2, 0u32, true), (u64::MAX / 2, 0, false), (2, 1, false)] {
            let mut snap = vec![];
            snap.extend(seg::SNAP);
            let mut head = vec![];
            [1, kept].iter().for_each(|x| head.extend(x.to_le_bytes()));
            [oldest, 1, oldest, 0]
                .iter()
                .for_each(|x| head.extend(x.to_le_bytes()));
            head.extend([0; 17]); // (no members)
            put_bytes(&mut head, b"[[],[],{},0,0,0,[]]");
            put_bytes(&mut head, b""); // (no edition's)
            let count = serde_json::to_vec(&crate::share::Count::default()).unwrap();
            put_bytes(&mut head, &count);
            put_bytes(&mut snap, &head);
            snap.extend(u32::MAX.to_le_bytes());
            let hash = xxhash_rust::xxh3::xxh3_64(&snap);
            snap.extend(hash.to_le_bytes());

            let mut w = vec![];
            let mut file = vec![];
            put_bytes(&mut file, b"snap-00000001");
            put(&mut w, FILE, &[&file, &snap]).unwrap();
            let e = Entry {
                index: oldest,
                term: 1,
                data: vec![0; 8].into(),
                ..Entry::default()
            };
            put(&mut w, ENTRY, &[&Peer::Have(e).encode().concat()]).unwrap();
            let mut of = BTreeMap::new();
            of.insert("snap-00000001", (snap.len(), crc32c::crc32c(&snap)));
            if kept > 0 {
                let junk = [0; 100];
                let mut file = vec![];
                put_bytes(&mut file, b"old-00000001");
                put(&mut w, FILE, &[&file, &junk]).unwrap();
                of.insert("old-00000001", (junk.len(), crc32c::crc32c(&junk)));
            }
            let end = serde_json::to_vec(&(oldest, [0u64; 0], [0u64; 0], of)).unwrap();
            put(&mut w, END, &[&end]).unwrap();
            let to = tempfile::tempdir().unwrap();
            let cfg = leader0_storage::Config {
                segment_size: 1 << 20,
                spares: 0,
                ..leader0_storage::Config::new(to.path().join(LOG))
            };
            let got = receive(
                &mut &w[..],
                to.path(),
                &cfg,
                &HardState::default(),
                (0, 0),
                |_, _| vec![],
                &|_| true,
            );
            assert_eq!(got.is_ok(), whole, "{oldest} {kept}: {got:?}");
        }
    }

    /// Why: `snap-1` and `snap-00000001` are one segment to what lists the files, and two files.
    #[test]
    fn a_copy_s_file_has_the_name_a_node_gives_it() {
        assert!(a_copy_s(b"snap-00000001"));
        assert!(a_copy_s(b"idx-4294967295"));
        assert!(!a_copy_s(b"idx-4294967296"));
        for name in [
            "snap-1",
            "snap-+0000001",
            "snap-000000001",
            "snap-",
            "log-00000001",
        ] {
            assert!(!a_copy_s(name.as_bytes()), "{name}");
        }
    }

    /// Why: a node said that it has its entries on its disk, and a write was acknowledged by that. The
    /// leader sends a copy through what it applied, which may be behind them as it has just started.
    #[test]
    fn a_copy_that_ends_before_the_node_s_own_log_is_refused() {
        // (its last entry's term, and place; the copy ends at 3 in term 2)
        for (mine, taken) in [
            ((2, 2), true),
            ((2, 3), true),
            ((1, 9), true),
            ((2, 4), false),
            ((3, 1), false),
        ] {
            let mut w = vec![];
            for (index, term) in [(1, 1), (2, 1), (3, 2)] {
                let e = Entry {
                    index,
                    term,
                    data: vec![0; 8].into(),
                    ..Entry::default()
                };
                put(&mut w, ENTRY, &[&Peer::Have(e).encode().concat()]).unwrap();
            }
            let of = BTreeMap::<String, (u64, u32)>::new();
            let end = serde_json::to_vec(&(3u64, [0u64; 0], [0u64; 0], of)).unwrap();
            put(&mut w, END, &[&end]).unwrap();
            let to = tempfile::tempdir().unwrap();
            let cfg = leader0_storage::Config {
                segment_size: 1 << 20,
                spares: 0,
                ..leader0_storage::Config::new(to.path().join(LOG))
            };
            let hard = HardState::default();
            let got = receive(
                &mut &w[..],
                to.path(),
                &cfg,
                &hard,
                mine,
                |_, _| vec![],
                &|_| true,
            );
            assert_eq!(got.is_ok(), taken, "{mine:?}: {got:?}");
            assert_eq!(to.path().join("new").exists(), taken);
        }
    }

    /// Why: a node takes the term of a copy's last entry for its own, and keeps it on its disk for
    /// good, so it is held to the bound that a peer's message is held to.
    #[test]
    fn a_copy_of_a_term_that_no_node_is_in_is_refused() {
        let t = crate::core::TERMS;
        // (of any of its entries, not only the last; and a log's terms never go back)
        for (terms, taken) in [
            (&[t][..], true),
            (&[t + 1], false),
            (&[t + 1, 1], false),
            (&[2, 1], false),
            (&[1, 1, 2], true),
        ] {
            let mut w = vec![];
            for (i, &term) in terms.iter().enumerate() {
                let e = Entry {
                    index: i as u64 + 1,
                    term,
                    data: vec![0; 8].into(),
                    ..Entry::default()
                };
                put(&mut w, ENTRY, &[&Peer::Have(e).encode().concat()]).unwrap();
            }
            let of = BTreeMap::<String, (u64, u32)>::new();
            let upto = terms.len() as u64;
            let end = serde_json::to_vec(&(upto, [0u64; 0], [0u64; 0], of)).unwrap();
            put(&mut w, END, &[&end]).unwrap();
            let to = tempfile::tempdir().unwrap();
            let cfg = leader0_storage::Config {
                segment_size: 1 << 20,
                spares: 0,
                ..leader0_storage::Config::new(to.path().join(LOG))
            };
            let got = receive(
                &mut &w[..],
                to.path(),
                &cfg,
                &HardState::default(),
                (0, 0),
                |_, _| vec![],
                &|_| true,
            );
            assert_eq!(got.is_ok(), taken, "{terms:?}: {got:?}");
        }
    }

    /// Why: entries with one left out would make a node that never starts again ("the log goes
    /// from entry 1 to 3"): the copy is refused, and asked for again.
    #[test]
    fn a_copy_with_an_entry_left_out_is_refused() {
        for (sent, whole) in [
            (vec![1, 2, 3], true),
            (vec![1, 3], false),
            (vec![2, 3], false),
            (vec![1, 2, 2, 3], false),
        ] {
            let mut w = vec![];
            for &index in &sent {
                let e = Entry {
                    index,
                    term: 1,
                    data: vec![0; 8].into(),
                    ..Entry::default()
                };
                let parts = Peer::Have(e).encode().concat();
                put(&mut w, ENTRY, &[&parts]).unwrap();
            }
            let end = (
                3u64,
                [0u64; 0],
                [0u64; 0],
                BTreeMap::<String, (u64, u32)>::new(),
            );
            let end = serde_json::to_vec(&end).unwrap();
            put(&mut w, END, &[&end]).unwrap();
            let to = tempfile::tempdir().unwrap();
            let cfg = leader0_storage::Config {
                segment_size: 1 << 20,
                spares: 0,
                ..leader0_storage::Config::new(to.path().join(LOG))
            };
            let got = receive(
                &mut &w[..],
                to.path(),
                &cfg,
                &HardState::default(),
                (0, 0),
                |_, _| vec![],
                &|_| true,
            );
            assert_eq!(got.is_ok(), whole, "{sent:?}: {got:?}");
        }
    }
}

#[cfg(kani)]
mod proofs {
    /// A peer names the files of its copy: none it may write leaves the copy's directory.
    #[kani::proof]
    #[kani::unwind(15)]
    fn a_copy_s_file_is_in_its_directory() {
        // ("idx-00000000" is twelve)
        let b: [u8; 13] = kani::any();
        let n: usize = kani::any();
        kani::assume(n <= b.len());
        let name = &b[..n];
        if super::a_copy_s(name) {
            assert!(!name.iter().any(|&c| c == b'/' || c == 0));
            assert!(
                [&b"idx-"[..], b"old-", b"snap-"]
                    .iter()
                    .any(|k| name.starts_with(k))
            );
        }
    }
}
