//! A sorted file: rows by key in blocks, an index of the blocks' first keys, and a footer.
//! Written once, never changed.
//!
//! ```text
//! block   rows: bytes shared with the key before, bytes not, value length and one (0: a
//!         removal), key's rest, value; then a crc32c over the file's number, the block's
//!         offset and its rows (a block read from the wrong place is damage)
//! index   each block's length, its first key's length and that key; sealed as a block is
//! footer  magic "LDR1", the file's number, the index's offset and length, rows; crc32c
//! ```

use crate::Disk;
use crate::bytes::{R, put, value_len};
use std::fs::File;
use std::io::{Error, ErrorKind, Result};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

const MAGIC: u32 = u32::from_le_bytes(*b"LDR1");
const FOOTER: usize = 40;
/// A block is closed once its rows reach this.
const BLOCK: usize = 4096;
/// Bytes written to a file between two of its syncs, so that they never flood the disk the
/// segment log syncs on.
const CHUNK: usize = 1 << 20;

pub fn path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("run-{id:016}"))
}

fn seal(id: u64, at: u64, b: &[u8]) -> [u8; 4] {
    let c = crc32c::crc32c(&id.to_le_bytes());
    let c = crc32c::crc32c_append(c, &at.to_le_bytes());
    crc32c::crc32c_append(c, b).to_le_bytes()
}

fn unseal(id: u64, at: u64, b: &[u8]) -> Option<&[u8]> {
    let (rows, crc) = b.split_at_checked(b.len().checked_sub(4)?)?;
    (seal(id, at, rows) == crc).then_some(rows)
}

/// A sorted file, open: its index in RAM, its blocks read as they are asked for (the page
/// cache keeps them; the store has no cache of its own).
pub struct Run {
    pub id: u64,
    pub len: u64,
    file: File,
    path: PathBuf,
    /// The blocks' first keys, end to end, and each one's end there with its block's offset.
    keys: Vec<u8>,
    blocks: Vec<(u32, u64)>,
    /// The end of the last block.
    end: u64,
    /// No manifest names it: removed with its last reader.
    pub dead: AtomicBool,
}

impl Drop for Run {
    fn drop(&mut self) {
        if self.dead.load(Ordering::Acquire) {
            let _ = std::fs::remove_file(&self.path);
        }
    }
}

/// A block's rows.
#[derive(Default)]
pub struct Block {
    raw: Vec<u8>,
    keys: Vec<u8>,
    /// Each row's key's end in `keys`, and its value in `raw` (None: a removal).
    rows: Vec<(u32, Option<(u32, u32)>)>,
}

impl Block {
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn key(&self, i: usize) -> &[u8] {
        let from = i.checked_sub(1).map_or(0, |p| self.rows[p].0 as usize);
        &self.keys[from..self.rows[i].0 as usize]
    }

    pub fn value(&self, i: usize) -> Option<&[u8]> {
        self.rows[i]
            .1
            .map(|(a, b)| &self.raw[a as usize..b as usize])
    }

    fn parse(&mut self, id: u64, at: u64) -> Option<()> {
        self.keys.clear();
        self.rows.clear();
        let rows = unseal(id, at, &self.raw)?;
        let (all, mut r, mut prev) = (rows.len(), R(rows), 0);
        while !r.0.is_empty() {
            let (shared, rest, v) = (r.len()?, r.len()?, r.len()?);
            let end = self.keys.len();
            if shared > end - prev {
                return None;
            }
            self.keys.extend_from_within(prev..prev + shared);
            self.keys.extend_from_slice(r.take(rest)?);
            let from = all - r.0.len();
            let value = match v {
                0 => None,
                v => Some((from as u32, (from + r.take(v - 1)?.len()) as u32)),
            };
            prev = end;
            self.rows.push((self.keys.len() as u32, value));
        }
        Some(())
    }
}

impl Run {
    pub fn open(dir: &Path, id: u64, len: u64) -> Result<Run> {
        let path = path(dir, id);
        let damaged = |what| {
            let e = format!("{}: {what}: damaged", path.display());
            Error::new(ErrorKind::InvalidData, e)
        };
        let file = File::open(&path)?;
        if file.metadata()?.len() != len || len < FOOTER as u64 {
            return Err(damaged("its length is not the manifest's"));
        }
        let mut foot = [0; FOOTER];
        file.read_exact_at(&mut foot, len - FOOTER as u64)?;
        let read = |b: &[u8]| -> Option<(u64, u64)> {
            let mut r = R(unseal(id, len, b)?);
            (r.u32()? == MAGIC && r.u64()? == id).then_some(())?;
            Some((r.u64()?, r.u64()?))
        };
        let (at, n) = read(&foot).ok_or_else(|| damaged("its footer"))?;
        if at.checked_add(n) != Some(len - FOOTER as u64) {
            return Err(damaged("its index's place"));
        }
        let mut b = vec![0; n as usize];
        file.read_exact_at(&mut b, at)?;
        let mut run = Run {
            id,
            len,
            file,
            keys: vec![],
            blocks: vec![],
            end: 0,
            dead: AtomicBool::new(false),
            path: path.clone(),
        };
        let mut index = |b: &[u8]| -> Option<()> {
            let mut r = R(unseal(id, at, b)?);
            while !r.0.is_empty() {
                let (len, k) = (r.num()?, r.len()?);
                run.keys.extend_from_slice(r.take(k)?);
                let end = u32::try_from(run.keys.len()).ok()?;
                run.blocks.push((end, run.end));
                run.end = run.end.checked_add(len)?;
            }
            (run.end == at).then_some(())
        };
        index(&b).ok_or_else(|| damaged("its index"))?;
        run.keys.shrink_to_fit();
        run.blocks.shrink_to_fit();
        Ok(run)
    }

    pub fn blocks(&self) -> usize {
        self.blocks.len()
    }

    fn first_key(&self, i: usize) -> &[u8] {
        let from = i.checked_sub(1).map_or(0, |p| self.blocks[p].0 as usize);
        &self.keys[from..self.blocks[i].0 as usize]
    }

    /// The block that holds `key` if any does.
    pub fn find(&self, key: &[u8]) -> Option<usize> {
        let (mut lo, mut hi) = (0, self.blocks.len());
        while lo < hi {
            let mid = lo.midpoint(hi);
            match self.first_key(mid) <= key {
                true => lo = mid + 1,
                false => hi = mid,
            }
        }
        lo.checked_sub(1)
    }

    pub fn read(&self, i: usize, into: &mut Block) -> Result<()> {
        let at = self.blocks[i].1;
        let end = self.blocks.get(i + 1).map_or(self.end, |b| b.1);
        into.raw.resize((end - at) as usize, 0);
        self.file.read_exact_at(&mut into.raw, at)?;
        into.parse(self.id, at).ok_or_else(|| {
            let e = format!("{}: the block at {at}: damaged", self.path.display());
            Error::new(ErrorKind::InvalidData, e)
        })
    }

    /// The row of `key`: None if the file has none, Some(None) for a removal.
    pub fn get(&self, key: &[u8]) -> Result<Option<Option<Vec<u8>>>> {
        let Some(i) = self.find(key) else {
            return Ok(None);
        };
        thread_local!(static READ: std::cell::RefCell<Block> = Default::default());
        READ.with_borrow_mut(|b| {
            self.read(i, b)?;
            let n = partition(b.len(), |i| b.key(i) < key);
            let found = n < b.len() && b.key(n) == key;
            let got = found.then(|| b.value(n).map(<[u8]>::to_vec));
            // (a block of one huge row is not kept)
            if b.raw.capacity() > 64 * BLOCK {
                *b = Block::default();
            }
            Ok(got)
        })
    }
}

/// The first of `0..n` for which `below` is false (all before it are true).
pub fn partition(n: usize, below: impl Fn(usize) -> bool) -> usize {
    let (mut lo, mut hi) = (0, n);
    while lo < hi {
        let mid = lo.midpoint(hi);
        match below(mid) {
            true => lo = mid + 1,
            false => hi = mid,
        }
    }
    lo
}

/// Writes a sorted file, its rows pushed in the order of their keys.
pub struct Writer<'a> {
    disk: &'a Disk,
    dir: &'a Path,
    id: u64,
    file: File,
    /// What is not written yet, from `at` in the file; the open block begins at `block`.
    buf: Vec<u8>,
    at: u64,
    block: usize,
    first: Vec<u8>,
    last: Vec<u8>,
    index: Vec<u8>,
    rows: u64,
    started: std::time::Instant,
}

impl<'a> Writer<'a> {
    pub fn new(disk: &'a Disk, dir: &'a Path, id: u64) -> Result<Writer<'a>> {
        Ok(Writer {
            file: File::create(path(dir, id))?,
            disk,
            dir,
            id,
            buf: Vec::with_capacity(CHUNK + 2 * BLOCK),
            at: 0,
            block: 0,
            first: vec![],
            last: vec![],
            index: vec![],
            rows: 0,
            started: leader0_storage::clock::now(),
        })
    }

    /// True once a chunk went out: a moment for what waits.
    pub fn push(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<bool> {
        let shared = match self.buf.len() == self.block {
            true => {
                self.first.clear();
                self.first.extend_from_slice(key);
                0
            }
            false => (key.iter().zip(&self.last))
                .take_while(|(a, b)| a == b)
                .count(),
        };
        put(&mut self.buf, shared as u64);
        put(&mut self.buf, (key.len() - shared) as u64);
        put(&mut self.buf, value_len(value));
        self.buf.extend_from_slice(&key[shared..]);
        self.buf.extend_from_slice(value.unwrap_or_default());
        self.last.truncate(shared);
        self.last.extend_from_slice(&key[shared..]);
        self.rows += 1;
        if self.buf.len() - self.block >= BLOCK {
            self.close_block();
        }
        let out = self.buf.len() >= CHUNK && self.block == self.buf.len();
        if out {
            self.write_out()?;
        }
        Ok(out)
    }

    fn close_block(&mut self) {
        let at = self.at + self.block as u64;
        let crc = seal(self.id, at, &self.buf[self.block..]);
        self.buf.extend_from_slice(&crc);
        put(&mut self.index, (self.buf.len() - self.block) as u64);
        put(&mut self.index, self.first.len() as u64);
        self.index.extend_from_slice(&self.first);
        self.block = self.buf.len();
    }

    fn write_out(&mut self) -> Result<()> {
        self.disk.write(&self.file, &self.buf, self.at)?;
        self.disk.sync(&self.file)?;
        self.at += self.buf.len() as u64;
        self.buf.clear();
        self.block = 0;
        Ok(())
    }

    /// How long this file is ahead of `rate` bytes a second.
    pub fn ahead(&self, rate: u64) -> std::time::Duration {
        std::time::Duration::from_secs_f64(self.at as f64 / rate as f64)
            .saturating_sub(leader0_storage::clock::now() - self.started)
    }

    /// The file whole and on disk, its name with it; None (and no file) for one of no rows.
    pub fn finish(mut self) -> Result<Option<Run>> {
        if self.rows == 0 {
            std::fs::remove_file(path(self.dir, self.id))?;
            return Ok(None);
        }
        if self.buf.len() > self.block {
            self.close_block();
        }
        let at = self.at + self.buf.len() as u64;
        let crc = seal(self.id, at, &self.index);
        self.buf.append(&mut self.index);
        self.buf.extend_from_slice(&crc);
        let foot = self.buf.len();
        let n = self.at + foot as u64 - at;
        self.buf.extend_from_slice(&MAGIC.to_le_bytes());
        for x in [self.id, at, n, self.rows] {
            self.buf.extend_from_slice(&x.to_le_bytes());
        }
        let len = self.at + self.buf.len() as u64 + 4;
        let crc = seal(self.id, len, &self.buf[foot..]);
        self.buf.extend_from_slice(&crc);
        self.write_out()?;
        self.disk.sync_dir(self.dir)?;
        Run::open(self.dir, self.id, len).map(Some)
    }
}
