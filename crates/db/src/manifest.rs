//! What the store is made of: its two logs and its sorted files. Written whole to a new file,
//! synced, renamed over the last, and the directory synced (`write`): a file is dropped or used
//! again only after that.

use crate::bytes::R;
use std::path::Path;

pub const NAME: &str = "MANIFEST";
const TMP: &str = "MANIFEST.tmp";
const MAGIC: u32 = u32::from_le_bytes(*b"LDM1");

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Manifest {
    /// The number the next file takes.
    pub next_file: u64,
    /// The number of the first commit the logs hold (everything before it is in the files).
    pub first_seq: u64,
    /// Each log's file and the generation of its frames, in the order they are written.
    pub logs: Vec<(u64, u64)>,
    /// Each sorted file and its length, oldest first.
    pub runs: Vec<(u64, u64)>,
}

impl Manifest {
    pub fn encode(&self) -> Vec<u8> {
        let mut b = MAGIC.to_le_bytes().to_vec();
        let mut n = |x: u64| b.extend_from_slice(&x.to_le_bytes());
        n(self.next_file);
        n(self.first_seq);
        for l in [&self.logs, &self.runs] {
            n(l.len() as u64);
            l.iter().for_each(|&(x, y)| {
                n(x);
                n(y)
            });
        }
        let crc = crc32c::crc32c(&b);
        b.extend_from_slice(&crc.to_le_bytes());
        b
    }

    pub fn decode(b: &[u8]) -> Option<Manifest> {
        let (body, crc) = b.split_at_checked(b.len().checked_sub(4)?)?;
        let mut r = R(body);
        if crc32c::crc32c(body).to_le_bytes() != crc || r.u32()? != MAGIC {
            return None;
        }
        let mut m = Manifest {
            next_file: r.u64()?,
            first_seq: r.u64()?,
            ..Default::default()
        };
        for l in [&mut m.logs, &mut m.runs] {
            for _ in 0..r.u64()? {
                l.push((r.u64()?, r.u64()?));
            }
        }
        r.0.is_empty().then_some(m)
    }

    pub fn write(&self, dir: &Path, disk: &crate::Disk) -> std::io::Result<()> {
        let tmp = dir.join(TMP);
        let f = std::fs::File::create(&tmp)?;
        disk.write(&f, &self.encode(), 0)?;
        disk.sync(&f)?;
        std::fs::rename(&tmp, dir.join(NAME))?;
        disk.sync_dir(dir)
    }
}
