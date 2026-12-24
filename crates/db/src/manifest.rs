//! What the store is made of: its two logs and its sorted files. Written whole to a new file,
//! synced, renamed over the last, and the directory synced (`write`): a file is dropped or used
//! again only after that.
//!
//! ```text
//! magic "LDM" and the store's format, next file, first commit, two logs, count of sorted files,
//! those; crc32c. A log is its file's number and its generation, a sorted file its number and
//! its length; every number after the magic is a u64, little-endian.
//! ```

use crate::bytes::R;
use crate::disk::{self, Syncs};
use std::io::Result;
use std::os::unix::fs::FileExt;
use std::path::Path;

pub const NAME: &str = "MANIFEST";
const TMP: &str = "MANIFEST.tmp";
const MAGIC: [u8; 3] = *b"LDM";
/// The format of all the store's files: a change to any of them is a new one.
const FORMAT: u8 = b'1';

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Manifest {
    /// The number the next file takes.
    pub next_file: u64,
    /// The number of the first commit the logs hold (everything before it is in the files).
    pub first_seq: u64,
    /// Each log's file and the generation of its frames, in the order they are written.
    pub logs: [(u64, u64); 2],
    /// Each sorted file and its length, oldest first.
    pub runs: Vec<(u64, u64)>,
}

/// Why a manifest is not read.
#[derive(Debug, PartialEq, Eq)]
pub enum Refused {
    Damaged,
    /// Another release's.
    Format(u8),
}

impl Manifest {
    pub fn encode(&self) -> Vec<u8> {
        let mut b = MAGIC.to_vec();
        b.push(FORMAT);
        let mut n = |x: u64| b.extend_from_slice(&x.to_le_bytes());
        n(self.next_file);
        n(self.first_seq);
        let pair = |&(x, y): &(u64, u64)| [x, y];
        self.logs.iter().flat_map(pair).for_each(&mut n);
        n(self.runs.len() as u64);
        self.runs.iter().flat_map(pair).for_each(&mut n);
        let crc = crc32c::crc32c(&b);
        b.extend_from_slice(&crc.to_le_bytes());
        b
    }

    pub fn decode(b: &[u8]) -> std::result::Result<Manifest, Refused> {
        let body = b.len().checked_sub(4).map(|n| b.split_at(n));
        let (body, crc) = body.ok_or(Refused::Damaged)?;
        if crc32c::crc32c(body).to_le_bytes() != crc {
            return Err(Refused::Damaged);
        }
        match body.strip_prefix(&MAGIC) {
            Some([FORMAT, rest @ ..]) => fields(R(rest)).ok_or(Refused::Damaged),
            Some([other, ..]) => Err(Refused::Format(*other)),
            _ => Err(Refused::Damaged),
        }
    }

    pub fn write(&self, dir: &Path, syncs: &Syncs) -> Result<()> {
        let tmp = dir.join(TMP);
        let f = disk::File::create(&tmp)?;
        f.write_all_at(&self.encode(), 0)?;
        syncs.file(&f)?;
        disk::rename(&tmp, dir.join(NAME))?;
        syncs.dir(dir)
    }
}

fn fields(mut r: R<'_>) -> Option<Manifest> {
    let (next_file, first_seq) = r.pair()?;
    let logs = [r.pair()?, r.pair()?];
    let n = r.u64()?;
    let mut runs = vec![];
    for _ in 0..n {
        runs.push(r.pair()?);
    }
    r.0.is_empty().then_some(Manifest {
        next_file,
        first_seq,
        logs,
        runs,
    })
}
