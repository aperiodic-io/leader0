//! A commit in the write-ahead log: one frame, self-validating as a segment log's record is.
//!
//! ```text
//!  0  4  magic "LDFR"
//!  4  4  len: header and rows, without the padding
//!  8  4  crc32c of bytes 12..len
//! 12  8  generation: of this use of the log's file (a frame of an earlier use is none of it)
//! 20  8  start: the frame's own offset in the file
//! 28  8  seq: the commit's number, one past the commit's before it, across the logs
//! 36  -  rows: key length, value length and one (0: a removal), key, value; padded to 8
//! ```

use crate::Layer;
use crate::bytes::{R, put, value_len};
use std::io::{Error, Result};

pub const MAGIC: u32 = u32::from_le_bytes(*b"LDFR");
pub const HEADER: usize = 36;
/// The largest commit (a small one in the tests, which make one larger).
pub const MAX: usize = if cfg!(test) { 4 << 20 } else { 1 << 30 };

/// Where a frame is: the log's generation, its offset, and its commit's number.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct At {
    pub generation: u64,
    pub start: u64,
    pub seq: u64,
}

/// The frame of `rows` at `at`, into `b` (empty).
pub fn encode(b: &mut Vec<u8>, at: At, rows: &Layer) -> Result<()> {
    b.resize(HEADER, 0);
    for (key, value) in rows {
        let value = value.as_deref();
        put(b, key.len() as u64);
        put(b, value_len(value));
        b.extend_from_slice(key);
        b.extend_from_slice(value.unwrap_or_default());
    }
    let len = b.len();
    if len > MAX {
        return Err(Error::other(format!("a commit of {len} bytes, over {MAX}")));
    }
    b[..4].copy_from_slice(&MAGIC.to_le_bytes());
    b[4..8].copy_from_slice(&(len as u32).to_le_bytes());
    b[12..20].copy_from_slice(&at.generation.to_le_bytes());
    b[20..28].copy_from_slice(&at.start.to_le_bytes());
    b[28..36].copy_from_slice(&at.seq.to_le_bytes());
    let crc = crc32c::crc32c(&b[12..]);
    b[8..12].copy_from_slice(&crc.to_le_bytes());
    b.resize(len.next_multiple_of(8), 0);
    Ok(())
}

/// The header at `b`, if one of this generation was written at `start`, whole or not.
pub fn header(b: &[u8], generation: u64, start: u64) -> Option<(usize, u64)> {
    let mut r = R(b);
    let (magic, len, _crc) = (r.u32()?, r.u32()? as usize, r.u32()?);
    let ours = magic == MAGIC && r.u64()? == generation && r.u64()? == start;
    let seq = r.u64()?;
    (ours && (HEADER..=MAX).contains(&len)).then_some((len, seq))
}

/// The frame at the head of `b`: its commit's number, its rows, and the bytes it takes.
pub fn decode(b: &[u8], generation: u64, start: u64) -> Option<(u64, &[u8], usize)> {
    let (len, seq) = header(b, generation, start)?;
    let f = b.get(..len)?;
    let crc = u32::from_le_bytes(f[8..12].try_into().ok()?);
    (crc32c::crc32c(&f[12..]) == crc).then(|| (seq, &f[HEADER..], len.next_multiple_of(8)))
}

/// A frame's rows; None: they are not rows, whatever its checksum says.
pub fn rows(mut r: R<'_>) -> Option<Layer> {
    let mut out = Layer::new();
    while !r.0.is_empty() {
        let (key, value) = next_row(&mut r)?;
        out.insert(key.into(), value.map(Into::into));
    }
    Some(out)
}

pub fn next_row<'a>(r: &mut R<'a>) -> Option<(&'a [u8], Option<&'a [u8]>)> {
    let (k, v) = (r.len()?, r.len()?);
    let key = r.take(k)?;
    match v {
        0 => Some((key, None)),
        v => Some((key, Some(r.take(v - 1)?))),
    }
}
