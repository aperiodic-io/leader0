//! A sorted file: rows by key in blocks, an index of the blocks' first keys, and a footer.
//! Written once, never changed.
//!
//! ```text
//! block   rows: bytes shared with the key before, bytes not, value length and one (0: a
//!         removal), key's rest, value; then a crc32c over the file's number, the block's
//!         offset and its rows (a block read from the wrong place is damage)
//! index   each block's length, its first key's length and that key; sealed as a block is
//! footer  the index's offset and length; sealed as a block at the file's length is
//! ```

use crate::Options;
use crate::bytes::{R, put, value_len};
use crate::disk::{self, File};
use std::io::Result;
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

const FOOTER: usize = 20;
/// A block is closed once its rows reach this, or a chunk (`Options::chunk`).
const BLOCK: usize = 4096;

pub fn path(dir: &Path, id: u64) -> PathBuf {
    dir.join(format!("run-{id:016}"))
}

pub fn seal(id: u64, at: u64, b: &[u8]) -> [u8; 4] {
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
    index: Index,
    /// No manifest names it any more: the file goes with its last reader.
    pub dead: AtomicBool,
}

impl Drop for Run {
    fn drop(&mut self) {
        if self.dead.load(Ordering::Acquire) {
            // (one that stays is removed by the next open: no manifest names it)
            let _ = disk::remove_file(&self.path);
        }
    }
}

/// Where a file's blocks are.
#[derive(Default)]
pub struct Index {
    /// The blocks' first keys, end to end, and each one's end there with its block's offset.
    keys: Vec<u8>,
    blocks: Vec<(u32, u64)>,
    /// The end of the last block.
    end: u64,
}

impl Index {
    pub fn parse(b: &[u8]) -> Option<Index> {
        let (mut r, mut index) = (R(b), Index::default());
        while !r.0.is_empty() {
            let (len, k) = (r.num()?, r.len()?);
            index.keys.extend_from_slice(r.take(k)?);
            let end = u32::try_from(index.keys.len()).ok()?;
            index.blocks.push((end, index.end));
            index.end = index.end.checked_add(len)?;
        }
        index.keys.shrink_to_fit();
        index.blocks.shrink_to_fit();
        (!index.blocks.is_empty()).then_some(index)
    }

    fn first_key(&self, i: usize) -> &[u8] {
        let from = i.checked_sub(1).map_or(0, |p| self.blocks[p].0 as usize);
        &self.keys[from..self.blocks[i].0 as usize]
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
        let (a, b) = self.rows[i].1?;
        Some(&self.raw[a as usize..b as usize])
    }

    /// The rows of `raw`, a block of file `id` at `at`; None: damaged, or of no rows.
    pub fn parse(&mut self, id: u64, at: u64) -> Option<()> {
        self.keys.clear();
        self.rows.clear();
        let rows = unseal(id, at, &self.raw)?;
        let (all, mut r, mut prev) = (rows.len(), R(rows), 0);
        while !r.0.is_empty() {
            let end = self.keys.len();
            let (shared, rest, value) = next_row(&mut r, end - prev)?;
            self.keys.extend_from_within(prev..prev + shared);
            self.keys.extend_from_slice(rest);
            prev = end;
            let end = all - r.0.len();
            let value = value.map(|v| ((end - v.len()) as u32, end as u32));
            self.rows.push((self.keys.len() as u32, value));
        }
        (!self.rows.is_empty()).then_some(())
    }

    #[cfg(any(test, kani, feature = "fuzz"))]
    pub fn of(raw: Vec<u8>) -> Block {
        Block {
            raw,
            ..Default::default()
        }
    }
}

/// A block's next row: how much of the key before it, of `prev` bytes, its key begins with, the
/// key's rest, and the value (None: a removal).
#[allow(clippy::type_complexity)]
pub fn next_row<'a>(r: &mut R<'a>, prev: usize) -> Option<(usize, &'a [u8], Option<&'a [u8]>)> {
    let (shared, rest, v) = (r.len()?, r.len()?, r.len()?);
    let rest = r.take(rest)?;
    let value = match v {
        0 => None,
        v => Some(r.take(v - 1)?),
    };
    (shared <= prev).then_some((shared, rest, value))
}

impl Run {
    pub fn open(dir: &Path, id: u64, len: u64) -> Result<Run> {
        let path = path(dir, id);
        let damaged = |what| crate::damaged(&path, format_args!("{what} is damaged"));
        let file = File::open(&path)?;
        let foot = len.checked_sub(FOOTER as u64);
        let Some(foot) = foot.filter(|_| file.metadata().is_ok_and(|m| m.len() == len)) else {
            return Err(damaged("its length"));
        };
        let mut b = vec![0; FOOTER];
        file.read_exact_at(&mut b, foot)?;
        let place = |b: &[u8]| {
            let mut r = R(unseal(id, len, b)?);
            let (at, n) = r.pair()?;
            (at.checked_add(n)? == foot).then_some((at, n))
        };
        let (at, n) = place(&b).ok_or_else(|| damaged("its footer"))?;
        b.resize(n as usize, 0);
        file.read_exact_at(&mut b, at)?;
        let index = unseal(id, at, &b).and_then(Index::parse);
        let index = index.filter(|i| i.end == at);
        let index = index.ok_or_else(|| damaged("its index"))?;
        Ok(Run {
            id,
            len,
            file,
            index,
            path,
            dead: AtomicBool::new(false),
        })
    }

    pub fn blocks(&self) -> usize {
        self.index.blocks.len()
    }

    /// The block that holds `key` if any does.
    pub fn find(&self, key: &[u8]) -> Option<usize> {
        partition(self.blocks(), |i| self.index.first_key(i) <= key).checked_sub(1)
    }

    pub fn read(&self, i: usize, into: &mut Block) -> Result<()> {
        let at = self.index.blocks[i].1;
        let end = self.index.blocks.get(i + 1).map_or(self.index.end, |b| b.1);
        into.raw.resize((end - at) as usize, 0);
        self.file.read_exact_at(&mut into.raw, at)?;
        into.parse(self.id, at)
            .ok_or_else(|| crate::damaged(&self.path, format_args!("the block at {at} is damaged")))
    }

    /// The row of `key`: None if the file has none, Some(None) for a removal.
    pub fn get(&self, key: &[u8]) -> Result<Option<Option<Vec<u8>>>> {
        let Some(i) = self.find(key) else {
            return Ok(None);
        };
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

thread_local!(
    /// The block `Run::get` read last on this thread, for its room.
    static READ: std::cell::RefCell<Block> = Default::default()
);

/// The room `Run::get` keeps on this thread.
#[cfg(test)]
pub fn kept() -> usize {
    READ.with_borrow(|b| b.raw.capacity())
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
    opts: &'a Options,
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
}

impl<'a> Writer<'a> {
    pub fn new(opts: &'a Options, dir: &'a Path, id: u64) -> Result<Writer<'a>> {
        Ok(Writer {
            file: File::create(path(dir, id))?,
            opts,
            dir,
            id,
            buf: vec![],
            at: 0,
            block: 0,
            first: vec![],
            last: vec![],
            index: vec![],
        })
    }

    /// The bytes that went to the disk with it: none, or a chunk (`Options::chunk`).
    pub fn push(&mut self, key: &[u8], value: Option<&[u8]>) -> Result<usize> {
        if self.buf.len() == self.block {
            self.first = key.to_vec();
            self.last.clear();
        }
        let same = key.iter().zip(&self.last).take_while(|(a, b)| a == b);
        let shared = same.count();
        put(&mut self.buf, shared as u64);
        put(&mut self.buf, (key.len() - shared) as u64);
        put(&mut self.buf, value_len(value));
        self.buf.extend_from_slice(&key[shared..]);
        self.buf.extend_from_slice(value.unwrap_or_default());
        self.last.truncate(shared);
        self.last.extend_from_slice(&key[shared..]);
        if self.buf.len() - self.block >= BLOCK.min(self.opts.chunk) {
            self.close_block();
            let n = self.buf.len();
            if n >= self.opts.chunk {
                self.write_out()?;
                return Ok(n);
            }
        }
        Ok(0)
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
        self.file.write_all_at(&self.buf, self.at)?;
        self.opts.syncs.file(&self.file)?;
        self.at += self.buf.len() as u64;
        self.buf.clear();
        self.block = 0;
        Ok(())
    }

    /// The file whole and on disk, its name with it (DbLog's `sync_file`); None, and no file, of
    /// no rows.
    pub fn finish(mut self) -> Result<Option<Run>> {
        if self.buf.len() > self.block {
            self.close_block();
        }
        if self.index.is_empty() {
            disk::remove_file(path(self.dir, self.id))?;
            return Ok(None);
        }
        let at = self.at + self.buf.len() as u64;
        let crc = seal(self.id, at, &self.index);
        self.buf.append(&mut self.index);
        self.buf.extend_from_slice(&crc);
        let foot = self.buf.len();
        let n = self.at + foot as u64 - at;
        for x in [at, n] {
            self.buf.extend_from_slice(&x.to_le_bytes());
        }
        let len = self.at + self.buf.len() as u64 + 4;
        let crc = seal(self.id, len, &self.buf[foot..]);
        self.buf.extend_from_slice(&crc);
        self.write_out()?;
        self.opts.syncs.dir(self.dir)?;
        Run::open(self.dir, self.id, len).map(Some)
    }
}
