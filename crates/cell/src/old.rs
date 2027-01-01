//! What streams keep past the log's cap, in a file of the node's own (`old-N`), sorted by stream:
//! made with snapshot N, which names it, of the one before and what the log is about to let go of
//! (`Keep` of crates/models/src/cell_log.rs). Which batches those are the table says
//! (`Sees`), so the nodes keep the same.
//!
//! A stream's part is its records and then their batches, all in the order that readers saw them; the parts,
//! then a directory of them, then the tail. A batch is checked by its own checksum, and against its record, as
//! it is read.
use crate::op;
use crate::read::Damaged;
use crate::seg::{
    DIR, Dir, Get, Index, REC, Segs, Unread, find, get_rec, key, name, place_if, put_rec, put_u64s,
};
use crate::table::{Rec, Stream, Table};
use crate::wal::Store;
use anyhow::{Context, Result, ensure};
use bytes::Bytes;
use leader0_wire::proto::Batch;
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::fs::File;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::rc::Rc;

const OLD: &[u8; 8] = b"L0COLD02";
pub const TAIL: u64 = 64;

/// What a file of what streams keep says of itself, at its end.
struct Tail {
    streams: u32,
    dir_crc: u32,
    dir_at: u64,
    batches: u64,
    events: u64,
    new: u64,
}

/// The tail `b`, which is at `at`: its directory ends where it begins.
fn tail(b: &[u8; TAIL as usize], at: u64) -> Result<Tail, Unread> {
    if &b[..8] != OLD {
        return Err(Unread("corrupt: not a file this version reads"));
    }
    let mut g = Get(&b[8..]);
    let t = Tail {
        streams: g.u32()?,
        dir_crc: g.u32()?,
        dir_at: g.u64()?,
        batches: g.u64()?,
        events: g.u64()?,
        new: g.u64()?,
    };
    let end = t.dir_at.checked_add(t.streams as u64 * DIR as u64);
    if g.u32()? != crc32c::crc32c(&b[..48]) || end != Some(at) {
        return Err(Unread("corrupt: a damaged tail"));
    }
    Ok(t)
}

/// Where a stream's records are, from its directory entry (past its key), how many, and their
/// checksum: all before the directory, at `dir_at`.
fn dir_ent(d: &[u8; DIR], dir_at: u64) -> Result<(u64, u32, u32), Unread> {
    let mut g = Get(&d[16..]);
    let (at, n, crc) = (g.u64()?, g.u32()?, g.u32()?);
    let end = at.checked_add(n as u64 * REC as u64);
    if end.is_none_or(|end| end > dir_at) {
        return Err(Unread("corrupt: records past the directory"));
    }
    Ok((at, n, crc))
}

#[derive(Debug)]
pub struct Old {
    file: File,
    pub path: PathBuf,
    pub n: u32,
    streams: u32,
    dir_at: u64,
    pub batches: u64,
    pub events: u64,
    /// Of the file.
    pub len: u64,
    /// Of `len`, what is here only since it waited at a gap: an entry the log still has showed it.
    pub new: u64,
    /// And of that, each tenant's: of one that was just made.
    pub of: crate::share::Bytes,
}

impl Old {
    pub fn open(dir: &Path, n: u32) -> Result<Old> {
        let path = name(dir, "old", n);
        let bad = || format!("corrupt: {} cut short or damaged", path.display());
        let file = File::open(&path).with_context(|| format!("open {}", path.display()))?;
        let len = file.metadata()?.len();
        let mut b = [0; TAIL as usize];
        let at = len.checked_sub(TAIL).with_context(bad)?;
        file.read_exact_at(&mut b, at)?;
        ensure!(
            b[..6] != OLD[..6] || &b[..8] == OLD,
            "corrupt: {} is no kept file this version reads",
            path.display()
        );
        let Tail {
            streams,
            dir_crc,
            dir_at,
            batches,
            events,
            new,
        } = tail(&b, at).with_context(bad)?;
        let old = Old {
            file,
            path: path.clone(),
            n,
            streams,
            dir_at,
            batches,
            events,
            len,
            new,
            of: Default::default(),
        };
        let (mut crc, mut dir) = (0, old.dir());
        while let Some((_, d)) = dir.head()? {
            crc = crc32c::crc32c_append(crc, &d);
        }
        ensure!(crc == dir_crc, bad());
        Ok(old)
    }

    fn dir(&self) -> Dir<'_> {
        Dir::new(&self.file, self.dir_at, self.streams)
    }

    /// The stream's records here, in their order, each with where its batch is.
    pub fn records(&self, stream: &str) -> Result<Vec<(Rec, u64)>> {
        match find(&self.file, self.dir_at, self.streams, key(stream))? {
            Some(d) => self.part(&d),
            None => Ok(vec![]),
        }
    }

    fn part(&self, d: &[u8; DIR]) -> Result<Vec<(Rec, u64)>> {
        let (at, n, crc) = dir_ent(d, self.dir_at)
            .with_context(|| format!("corrupt: a damaged directory in {}", self.path.display()))?;
        let mut b = vec![0; n as usize * REC];
        self.file.read_exact_at(&mut b, at)?;
        ensure!(
            crc32c::crc32c(&b) == crc,
            "corrupt: damaged records in {}",
            self.path.display()
        );
        let (mut g, mut at) = (Get(&b), at + b.len() as u64);
        let rec = |_| {
            let r = get_rec(&mut g)?;
            at += r.len as u64;
            Ok((r, at - r.len as u64))
        };
        let recs: Vec<_> = (0..n).map(rec).collect::<Result<_, Unread>>()?;
        // (their batches too: a file made of them is that long)
        ensure!(
            at <= self.dir_at,
            "corrupt: batches past the end of {}",
            self.path.display()
        );
        Ok(recs)
    }

    /// Every record here, with its stream's key and where its batch is.
    pub fn each(&self, mut f: impl FnMut(u128, (Rec, u64)) -> Result<()>) -> Result<()> {
        let mut dir = self.dir();
        while let Some((k, d)) = dir.head()? {
            for r in self.part(&d)? {
                f(k, r)?;
            }
        }
        Ok(())
    }

    /// Writes the batch at `at` again, as a peer has it, for good.
    pub fn put(&self, at: u64, b: &[u8]) -> Result<()> {
        // (by its name: `file` is open to read. One that is gone is not read again either)
        match File::options().write(true).open(&self.path) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            f => {
                let f = f?;
                f.write_all_at(b, at)?;
                Ok(f.sync_data()?)
            }
        }
    }

    /// None: it does not read.
    pub fn batch(&self, (r, at): &(Rec, u64)) -> Result<Option<Bytes>> {
        let mut b = vec![0; r.len as usize];
        let read = self.file.read_exact_at(&mut b, *at).is_ok();
        let b = Bytes::from(b);
        let whole = read && Batch::parse(b.clone()).is_ok() && op::ident(&b) == r.ident;
        Ok(whole.then_some(b))
    }
}

/// Makes `old-n`: of `old` and what the entries from `from` to where `t` has the log begin hold (`idx`: the indexes that
/// have some of them), all that readers see of it by table `t`, whose rows `row` gives by key,
/// asked in their order. `count` is told what each stream takes. None if that is nothing.
pub fn merge(
    (dir, room): (&Path, &dyn Fn(u64) -> bool),
    n: u32,
    (old, idx, from): (Option<&Old>, &[Index], u64),
    (store, segs): (&Store, &Segs),
    t: &Table,
    mut row: impl FnMut(u128) -> Result<Option<Stream>>,
    count: &mut dyn FnMut(&str, u64),
) -> Result<Option<Old>> {
    let mut olds = old.map(Old::dir);
    let mut news: Vec<_> = idx.iter().map(|i| (i, i.dir())).collect();
    let (mut parts, mut batches, mut events, mut late) = (vec![], 0u64, 0u64, 0u64);
    // where each batch from the log goes here, and its stream
    let todo = RefCell::new(Vec::<(Rec, u64, Rc<str>)>::new());
    let write = |w: &mut dyn std::io::Write| {
        let mut at = 0;
        loop {
            let keys = olds.iter_mut().chain(news.iter_mut().map(|(_, d)| d));
            let keys: Vec<_> = keys.map(Dir::key).collect::<Result<_>>()?;
            let Some(k) = keys.into_iter().flatten().min() else {
                break;
            };
            let mut recs: Vec<(Rec, Option<u64>)> = vec![];
            if let (Some(o), Some(d)) = (old, olds.as_mut())
                && let Some(d) = d.take(k)?
            {
                recs.extend(o.part(&d)?.into_iter().map(|(r, at)| (r, Some(at))));
            }
            for (i, d) in &mut news {
                if let Some(d) = d.take(k)? {
                    let new = i.part(&d)?.0.into_iter();
                    let new = new.filter(|r| (from..t.left.oldest).contains(&r.idx));
                    recs.extend(new.map(|r| (r, None)));
                }
            }
            if recs.is_empty() {
                continue;
            }
            let Some(s) = row(k)? else { continue };
            let sees = t.sees(&s);
            recs.retain(|(r, _)| s.log(r.lid).is_some());
            // (of what was here, one that waited at a gap may be newer than some that come)
            recs.sort_unstable_by_key(|(r, _)| r.upto);
            let gone = recs.iter().rposition(|(r, _)| !sees.has(r.born()));
            recs.drain(..gone.map_or(0, |i| i + 1));
            if recs.is_empty() {
                continue;
            }
            let mut b = vec![];
            recs.iter().for_each(|(r, _)| put_rec(&mut b, r));
            parts.extend(k.to_le_bytes());
            put_u64s(&mut parts, &[at]);
            parts.extend((recs.len() as u32).to_le_bytes());
            parts.extend(crc32c::crc32c(&b).to_le_bytes());
            w.write_all(&b)?;
            at += b.len() as u64;
            let name = Rc::<str>::from(&*s.name);
            let batches_of: u64 = recs.iter().map(|(r, _)| r.len as u64).sum();
            count(&name, (DIR + b.len()) as u64 + batches_of);
            for (r, was) in recs {
                // (as it is, if it is damaged or does not read too: a peer has it when it is asked for)
                b.clear();
                b.resize(r.len as usize, 0);
                match (segs.mended(&name, &r), was, old) {
                    (Some(Some(m)), ..) => b.copy_from_slice(&m),
                    (_, Some(was), Some(o)) => _ = o.file.read_exact_at(&mut b, was),
                    _ => todo.borrow_mut().push((r, at, name.clone())),
                }
                w.write_all(&b)?;
                at += b.len() as u64;
                // (one that a later entry showed is counted by the index that has it, while there is one)
                let new = r.seen >= t.left.oldest;
                (batches, events) = (
                    batches + !new as u64,
                    events + if new { 0 } else { r.count as u64 },
                );
                late += if new { REC as u64 + r.len as u64 } else { 0 };
            }
        }
        w.write_all(&parts)?;
        let mut b = OLD.to_vec();
        b.extend(((parts.len() / DIR) as u32).to_le_bytes());
        b.extend(crc32c::crc32c(&parts).to_le_bytes());
        put_u64s(&mut b, &[at, batches, events, late]);
        b.extend(crc32c::crc32c(&b).to_le_bytes());
        b.resize(TAIL as usize, 0);
        Ok(w.write_all(&b)?)
    };
    let p = name(dir, "old", n);
    // (the log's entries hold many streams' batches: each is read once, in its turn)
    place_if(room, &p, write, |f| {
        let mut todo = todo.take();
        todo.sort_unstable_by_key(|t| (t.0.idx, t.0.off));
        let mut e = (0, Bytes::new());
        for (r, at, stream) in &todo {
            // (a peer that let go of the entry has none of it: a later drop took it, as it will here)
            if segs.mended(stream, r).is_some() {
                continue;
            }
            if e.0 != r.idx {
                let b = store.entry(r.idx).with_context(|| {
                    let of = todo.iter().filter(|t| t.0.idx == r.idx);
                    let of: BTreeSet<_> = of.map(|t| t.2.to_string()).collect();
                    Damaged(r.idx, of.into_iter().collect())
                })?;
                e = (
                    r.idx,
                    b.with_context(|| format!("entry {} is not here", r.idx))?,
                );
            }
            let b = e.1.get(r.off as usize..r.off as usize + r.len as usize);
            f.write_all_at(b.context("corrupt: an index past its entry")?, *at)?;
        }
        Ok(())
    })?;
    let o = Old::open(dir, n)?;
    if o.streams == 0 {
        std::fs::remove_file(p)?;
        return Ok(None);
    }
    Ok(Some(o))
}

#[cfg(test)]
mod model {
    use super::*;

    /// Why: a batch counts as put back only once it is written: a file that is gone is not read again,
    /// and one that cannot be opened has it damaged still.
    #[test]
    fn a_batch_is_put_in_its_file_or_said_not_to_be() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("old-1");
        std::fs::write(&path, b"....").unwrap();
        let mut old = Old {
            file: File::open(&path).unwrap(),
            path: path.clone(),
            n: 1,
            streams: 0,
            dir_at: 0,
            batches: 0,
            events: 0,
            len: 4,
            new: 0,
            of: Default::default(),
        };
        old.put(1, b"ab").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b".ab.");
        old.path = dir.path().join("gone");
        old.put(1, b"ab").unwrap();
        assert!(!old.path.exists());
        old.path = dir.path().into();
        assert!(old.put(1, b"ab").is_err());
    }
}

#[cfg(test)]
mod props {
    use super::*;

    /// An `old-1` of no records, its tail and directory as given, the checksums right.
    fn file(dir: &Path, entries: &[[u8; DIR]], dir_at: u64) {
        let parts = entries.concat();
        let mut b = OLD.to_vec();
        b.extend((entries.len() as u32).to_le_bytes());
        b.extend(crc32c::crc32c(&parts).to_le_bytes());
        put_u64s(&mut b, &[dir_at, 0, 0, 0]);
        b.extend(crc32c::crc32c(&b).to_le_bytes());
        b.resize(TAIL as usize, 0);
        std::fs::write(name(dir, "old", 1), [parts, b].concat()).unwrap();
    }

    /// Why: records that run into the directory are read as batches of another stream.
    #[test]
    fn records_that_run_into_the_directory_are_refused() {
        let mut d = [0; DIR];
        d[24..28].copy_from_slice(&10u32.to_le_bytes());
        assert!(dir_ent(&d, 10 * REC as u64 - 1).is_err());
        assert!(dir_ent(&d, 10 * REC as u64).is_ok());
    }

    /// Why: a size that a damaged or a made-up file names must be an error, never an overflow
    /// that stops the node, or an allocation of more than the file holds.
    #[test]
    fn a_size_past_the_file_is_refused() {
        let dir = tempfile::tempdir().unwrap();
        file(dir.path(), &[], u64::MAX);
        let mut d = [0; DIR];
        d[..16].copy_from_slice(&key("s").to_le_bytes());
        assert!(Old::open(dir.path(), 1).is_err());
        // one stream of more records than there is room for before the directory
        d[24..28].copy_from_slice(&u32::MAX.to_le_bytes());
        file(dir.path(), &[d], 0);
        assert!(Old::open(dir.path(), 1).unwrap().records("s").is_err());

        // one record, of a batch that the file has no room for: what is made of it would be
        // that long
        for (len, whole) in [(4, true), (5, false), (u32::MAX, false)] {
            let mut r = Vec::new();
            put_rec(
                &mut r,
                &Rec {
                    lid: 0,
                    count: 1,
                    first: 0,
                    idx: 1,
                    seen: 1,
                    off: 0,
                    len,
                    ident: 0,
                    accept_ms: 0,
                    upto: 0,
                    prev: (0, 0),
                },
            );
            d[16..24].copy_from_slice(&0u64.to_le_bytes());
            d[24..28].copy_from_slice(&1u32.to_le_bytes());
            d[28..32].copy_from_slice(&crc32c::crc32c(&r).to_le_bytes());
            r.extend([0; 4]); // (the batch)
            let at = r.len() as u64;
            r.extend(d);
            let mut b = OLD.to_vec();
            b.extend(1u32.to_le_bytes());
            b.extend(crc32c::crc32c(&d).to_le_bytes());
            put_u64s(&mut b, &[at, 1, 1, 0]);
            b.extend(crc32c::crc32c(&b).to_le_bytes());
            b.resize(TAIL as usize, 0);
            std::fs::write(name(dir.path(), "old", 1), [r, b].concat()).unwrap();
            let got = Old::open(dir.path(), 1).unwrap().records("s");
            assert_eq!(got.is_ok(), whole, "{len}: {got:?}");
        }
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    fn crc_any(_: &[u8]) -> u32 {
        kani::any()
    }

    /// Whatever its checksum is taken to be: a tail never panics, and its directory is the
    /// bytes before it.
    #[kani::proof]
    #[kani::stub(crc32c::crc32c, crc_any)]
    #[kani::unwind(10)]
    fn a_tail_s_directory_ends_where_it_begins() {
        let b: [u8; TAIL as usize] = kani::any();
        let at: u64 = kani::any();
        if let Ok(t) = tail(&b, at) {
            assert!(t.dir_at + t.streams as u64 * DIR as u64 == at && b[..8] == *OLD);
        }
    }

    #[kani::proof]
    fn a_kept_stream_s_records_are_before_the_directory() {
        let d: [u8; DIR] = kani::any();
        let dir_at: u64 = kani::any();
        if let Ok((at, n, _)) = dir_ent(&d, dir_at) {
            assert!(at + n as u64 * REC as u64 <= dir_at);
        }
    }
}
