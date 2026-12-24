//! A commit in the write-ahead log: one frame, self-validating as a segment log's record is.
//!
//! ```text
//!  0  4  magic "LDF1" (the format's number is its last byte)
//!  4  4  len: header and rows, without the padding
//!  8  4  crc32c of bytes 12..len
//! 12  8  generation: of this use of the log's file (a frame of an earlier use is none of it)
//! 20  8  start: the frame's own offset in the file
//! 28  8  seq: the commit's number, one past the commit's before it, across the logs
//! 36  -  rows: key length, value length and one (0: a removal), key, value; padded to 8
//! ```

use crate::bytes::{R, put, value_len};

pub const MAGIC: u32 = u32::from_le_bytes(*b"LDF1");
pub const HEADER: usize = 36;
/// The largest commit.
pub const MAX: usize = 1 << 30;

/// Where a frame is: the log's generation, its offset, and its commit's number.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct At {
    pub generation: u64,
    pub start: u64,
    pub seq: u64,
}

/// Starts a frame in `b` (empty): `row`s follow, then `end`.
pub fn begin(b: &mut Vec<u8>) {
    b.resize(HEADER, 0);
}

pub fn row(b: &mut Vec<u8>, key: &[u8], value: Option<&[u8]>) {
    put(b, key.len() as u64);
    put(b, value_len(value));
    b.extend_from_slice(key);
    b.extend_from_slice(value.unwrap_or_default());
}

/// Seals the frame begun in `b`; false where it is over `MAX`.
#[must_use]
pub fn end(b: &mut Vec<u8>, at: At) -> bool {
    let len = b.len();
    if len > MAX {
        return false;
    }
    b[..4].copy_from_slice(&MAGIC.to_le_bytes());
    b[4..8].copy_from_slice(&(len as u32).to_le_bytes());
    b[12..20].copy_from_slice(&at.generation.to_le_bytes());
    b[20..28].copy_from_slice(&at.start.to_le_bytes());
    b[28..36].copy_from_slice(&at.seq.to_le_bytes());
    let crc = crc32c::crc32c(&b[12..]);
    b[8..12].copy_from_slice(&crc.to_le_bytes());
    b.resize(len.next_multiple_of(8), 0);
    true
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

/// The next of a frame's rows, taken from `rows`.
pub fn next_row<'a>(rows: &mut R<'a>) -> Option<(&'a [u8], Option<&'a [u8]>)> {
    let k = rows.len()?;
    let v = rows.len()?;
    let key = rows.take(k)?;
    match v {
        0 => Some((key, None)),
        v => Some((key, Some(rows.take(v - 1)?))),
    }
}
