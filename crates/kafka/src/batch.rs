//! Kafka's record batch (magic 2: CRC-32C over everything after it, varint records, the
//! whole batch's records compressed with gzip, snappy, lz4 or zstd), and the envelope a record
//! is stored in as an owned stream's event. A produced batch is untrusted bytes: it is read
//! with checked reads, decompressed to a bound, and refused whole when anything is off
//! (`props`, `#[cfg(kani)] mod proofs`).

use super::codec::Rd;
use super::codec::{Malformed, Result, check};
use super::producer::Identity;
use bytes::{BufMut, Bytes, BytesMut};
use std::io::{Read, Write};

/// The most a partition's record set may hold in a Produce, on the wire and once
/// decompressed: past it the partition is answered `MESSAGE_TOO_LARGE`. With
/// `leader0_wire::proto::MAX_EVENTS_PER_BATCH` records at most, and an envelope's overhead on
/// each, the records always fit one owned-stream append (`leader0_wire::proto::MAX_BATCH_BYTES`).
pub const MAX_RECORDS_BYTES: usize = 4 << 20;

/// The codec of a batch, as its attributes' low 3 bits name it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Compression {
    None = 0,
    Gzip = 1,
    Snappy = 2,
    Lz4 = 3,
    Zstd = 4,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KafkaRecord {
    pub offset: i64,
    pub timestamp_ms: i64,
    pub key: Option<Bytes>,
    pub value: Option<Bytes>,
    pub headers: Vec<(String, Option<Bytes>)>,
}

/// Why a produced record set is refused, each with the error code its partition is answered.
#[derive(Debug, PartialEq, Eq)]
pub enum BatchDecodeError {
    /// `CORRUPT_MESSAGE`: a CRC, a length, a varint or a compressed payload that is damaged.
    Corrupt(&'static str),
    /// `UNSUPPORTED_COMPRESSION_TYPE`: a codec number Kafka does not have.
    UnsupportedCompression(i16),
    /// `MESSAGE_TOO_LARGE`: over `MAX_RECORDS_BYTES`, or more records than an append takes.
    TooLarge,
    /// An unsupported batch type, including transactions and control markers.
    Unsupported(&'static str),
}

fn corrupt(e: Malformed) -> BatchDecodeError {
    BatchDecodeError::Corrupt(e.0)
}

use BatchDecodeError::Corrupt;

/// A compressed payload that does not decompress.
fn damaged<E>(_: E) -> BatchDecodeError {
    Corrupt("damaged compressed records")
}

/// A zigzag varint (an `i32`) of a record.
fn varint(r: &mut Rd) -> Result<i32> {
    let u = r.uvarint()?;
    Ok(((u >> 1) as i32) ^ -((u & 1) as i32))
}

/// A zigzag varlong (an `i64`) of at most 10 bytes: the tenth holds the 64th bit alone, and
/// so ends it.
fn varlong(r: &mut Rd) -> Result<i64> {
    let (mut u, mut i) = (0u64, 0);
    loop {
        let b = r.take(1)?[0];
        check(i < 9 || b <= 1, "a varlong past 64 bits")?;
        u |= ((b & 0x7f) as u64) << (7 * i);
        if b & 0x80 == 0 {
            return Ok(((u >> 1) as i64) ^ -((u & 1) as i64));
        }
        i += 1;
    }
}

fn put_varlong(buf: &mut BytesMut, v: i64) {
    let mut u = ((v << 1) ^ (v >> 63)) as u64;
    while u >= 0x80 {
        buf.put_u8((u as u8) | 0x80);
        u >>= 7;
    }
    buf.put_u8(u as u8);
}

/// A varint-length byte string of a record: `None` for `-1`.
fn var_bytes(r: &mut Rd) -> Result<Option<Bytes>> {
    let n = varint(r)?;
    check(n >= -1, "a negative length")?;
    Ok(match usize::try_from(n) {
        Ok(n) => Some(Bytes::copy_from_slice(r.take(n)?)),
        Err(_) => None,
    })
}

fn put_var_bytes(buf: &mut BytesMut, v: Option<&[u8]>) {
    match v {
        None => put_varlong(buf, -1),
        Some(v) => {
            put_varlong(buf, v.len() as i64);
            buf.put_slice(v);
        }
    }
}

const XERIAL: &[u8; 8] = b"\x82SNAPPY\0";

fn compress(codec: Compression, raw: &[u8]) -> anyhow::Result<Vec<u8>> {
    Ok(match codec {
        Compression::None => raw.to_vec(),
        Compression::Gzip => {
            let mut e = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
            e.write_all(raw)?;
            e.finish()?
        }
        Compression::Snappy => snap::raw::Encoder::new().compress_vec(raw)?,
        Compression::Lz4 => {
            // (independent blocks: Kafka's Java reader takes no linked ones)
            let info = lz4_flex::frame::FrameInfo::new()
                .block_mode(lz4_flex::frame::BlockMode::Independent);
            let mut e = lz4_flex::frame::FrameEncoder::with_frame_info(info, Vec::new());
            e.write_all(raw)?;
            e.finish()?
        }
        Compression::Zstd => zstd::stream::encode_all(raw, 3)?,
    })
}

/// Snappy, raw or in the xerial framing the Java client writes (a magic, two version words,
/// then length-prefixed raw blocks), to at most `limit` bytes.
fn unsnappy(mut input: &[u8], limit: usize) -> Result<Vec<u8>, BatchDecodeError> {
    let mut out = Vec::new();
    let block = |b: &[u8], out: &mut Vec<u8>| {
        let n = snap::raw::decompress_len(b).map_err(damaged)?;
        if n > limit - out.len() {
            return Err(BatchDecodeError::TooLarge);
        }
        let at = out.len();
        out.resize(at + n, 0);
        snap::raw::Decoder::new()
            .decompress(b, &mut out[at..])
            .map_err(damaged)?;
        Ok(())
    };
    if !input.starts_with(XERIAL) {
        block(input, &mut out)?;
        return Ok(out);
    }
    input = input.get(16..).ok_or(Corrupt("xerial header cut short"))?;
    let mut r = Rd::new(input, false);
    while !r.buf.is_empty() {
        let n = r.i32().map_err(corrupt)?;
        let n = usize::try_from(n).map_err(|_| Corrupt("a negative length"))?;
        block(r.take(n).map_err(corrupt)?, &mut out)?;
    }
    Ok(out)
}

/// SHA-256 of a batch: an idempotent producer's retry is the same batch byte for byte
/// (`producer::ProducerIndex::decide`).
fn digest(batch: &[u8]) -> [u8; 32] {
    let mut d = [0; 32];
    d.copy_from_slice(ring::digest::digest(&ring::digest::SHA256, batch).as_ref());
    d
}

/// `compressed` decompressed with codec `codec`, to at most `limit` bytes.
fn decompress(codec: i16, compressed: &[u8], limit: usize) -> Result<Vec<u8>, BatchDecodeError> {
    let mut out = Vec::new();
    let bounded = |r: &mut dyn Read, out: &mut Vec<u8>| -> Result<(), BatchDecodeError> {
        r.take(limit as u64 + 1).read_to_end(out).map_err(damaged)?;
        match out.len() > limit {
            true => Err(BatchDecodeError::TooLarge),
            false => Ok(()),
        }
    };
    match codec {
        0 => out.extend_from_slice(compressed),
        1 => bounded(&mut flate2::read::MultiGzDecoder::new(compressed), &mut out)?,
        2 => out = unsnappy(compressed, limit)?,
        3 => bounded(
            &mut lz4_flex::frame::FrameDecoder::new(compressed),
            &mut out,
        )?,
        4 => bounded(
            &mut zstd::stream::read::Decoder::new(compressed).map_err(damaged)?,
            &mut out,
        )?,
        other => return Err(BatchDecodeError::UnsupportedCompression(other)),
    }
    Ok(out)
}

/// Encodes `records` as one batch of codec `codec`, its offsets from `base_offset` (each
/// record's `offset` names its own: the deltas are theirs).
pub fn encode_record_batch_with_codec(
    base_offset: i64,
    records: &[KafkaRecord],
    codec: Compression,
) -> anyhow::Result<Bytes> {
    anyhow::ensure!(!records.is_empty(), "empty record batch");
    let first_ts = records[0].timestamp_ms;
    let max_ts = records
        .iter()
        .map(|r| r.timestamp_ms)
        .max()
        .unwrap_or(first_ts);
    let last = records
        .iter()
        .map(|r| r.offset - base_offset)
        .max()
        .unwrap_or(0);
    let mut raw = BytesMut::new();
    for rec in records {
        let mut body = BytesMut::new();
        body.put_i8(0);
        put_varlong(&mut body, rec.timestamp_ms.wrapping_sub(first_ts));
        put_varlong(&mut body, rec.offset - base_offset);
        put_var_bytes(&mut body, rec.key.as_deref());
        put_var_bytes(&mut body, rec.value.as_deref());
        put_varlong(&mut body, rec.headers.len() as i64);
        for (hk, hv) in &rec.headers {
            put_var_bytes(&mut body, Some(hk.as_bytes()));
            put_var_bytes(&mut body, hv.as_deref());
        }
        put_varlong(&mut raw, body.len() as i64);
        raw.put_slice(&body);
    }
    let payload = compress(codec, &raw)?;
    let mut after_crc = BytesMut::with_capacity(40 + payload.len());
    after_crc.put_i16(codec as i16);
    after_crc.put_i32(last as i32);
    after_crc.put_i64(first_ts);
    after_crc.put_i64(max_ts);
    after_crc.put_i64(-1); // producerId
    after_crc.put_i16(-1); // producerEpoch
    after_crc.put_i32(-1); // baseSequence
    after_crc.put_i32(records.len() as i32);
    after_crc.put_slice(&payload);
    let mut out = BytesMut::with_capacity(21 + after_crc.len());
    out.put_i64(base_offset);
    out.put_i32((9 + after_crc.len()) as i32);
    out.put_i32(0); // partitionLeaderEpoch
    out.put_i8(2);
    out.put_u32(crc32c::crc32c(&after_crc));
    out.put_slice(&after_crc);
    Ok(out.freeze())
}

/// An uncompressed batch of `records` from `base_offset`.
pub fn encode_record_batch(base_offset: i64, records: &[KafkaRecord]) -> anyhow::Result<Bytes> {
    encode_record_batch_with_codec(base_offset, records, Compression::None)
}

/// The size of a batch header up to its records.
const HEADER: usize = 61;

/// Reads one batch off the front of `buf`: its records, and the bytes it took. `budget` is
/// what its records may still take decompressed, and `count` how many more there may be.
fn decode_one(
    buf: &[u8],
    budget: usize,
    count: usize,
) -> Result<(Vec<KafkaRecord>, usize, Option<Identity>), BatchDecodeError> {
    let mut r = Rd::new(buf, false);
    let base_offset = r.i64().map_err(corrupt)?;
    let len = r.i32().map_err(corrupt)?;
    let len = usize::try_from(len)
        .ok()
        .filter(|&l| l >= HEADER - 12)
        .ok_or(Corrupt("a batch length below its header"))?;
    let mut r = Rd::new(r.take(len).map_err(corrupt)?, false);
    let _leader_epoch = r.i32().map_err(corrupt)?;
    let magic = r.i8().map_err(corrupt)?;
    if magic != 2 {
        return Err(Corrupt("a record batch of a magic other than 2"));
    }
    let crc = r.i32().map_err(corrupt)? as u32;
    if crc != crc32c::crc32c(r.buf) {
        return Err(Corrupt("record batch CRC-32C mismatch"));
    }
    let attributes = r.i16().map_err(corrupt)?;
    let last_delta = r.i32().map_err(corrupt)?;
    let base_ts = r.i64().map_err(corrupt)?;
    let _max_ts = r.i64().map_err(corrupt)?;
    let producer_id = r.i64().map_err(corrupt)?;
    let epoch = r.i16().map_err(corrupt)?;
    let seq = r.i32().map_err(corrupt)?;
    let n = r.i32().map_err(corrupt)?;
    if attributes & 0x20 != 0 {
        return Err(BatchDecodeError::Unsupported("a control batch"));
    }
    if attributes & 0x10 != 0 {
        return Err(BatchDecodeError::Unsupported("a transactional batch"));
    }
    let identity = if producer_id >= 0 {
        if epoch < 0 || seq < 0 || n <= 0 || last_delta != n - 1 {
            return Err(Corrupt("invalid producer fields"));
        }
        let digest = digest(&buf[..12 + len]);
        Some(Identity {
            id: producer_id,
            epoch,
            seq,
            count: n,
            digest,
        })
    } else {
        if (producer_id, epoch, seq) != (-1, -1, -1) {
            return Err(Corrupt("invalid producer sentinel"));
        }
        None
    };
    let n = usize::try_from(n).map_err(|_| Corrupt("a negative record count"))?;
    if n > count {
        return Err(BatchDecodeError::TooLarge);
    }
    let raw = decompress(attributes & 0x07, r.buf, budget)?;
    // (a record takes 7 bytes at least: a count past that is damage, not an allocation)
    if n > raw.len() / 7 {
        return Err(Corrupt("more records than their bytes carry"));
    }
    let mut r = Rd::new(&raw, false);
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let rec_len = varint(&mut r).map_err(corrupt)?;
        let rec_len = usize::try_from(rec_len).map_err(|_| Corrupt("a negative length"))?;
        let rec = r.take(rec_len).map_err(corrupt)?;
        // (an idempotent batch's records are at their own deltas, 0, 1, ...: none skipped)
        let own = identity.map(|_| i as i32);
        out.push(decode_record(rec, base_offset, base_ts, own)?);
    }
    if !r.buf.is_empty() {
        return Err(Corrupt("bytes after a batch's records"));
    }
    Ok((out, 12 + len, identity))
}

/// One record of a batch (its bytes, past its length), its offset and time from the batch's
/// bases: refused if it is not exactly its fields, or, `own` given, its offset delta is not that.
fn decode_record(
    rec: &[u8],
    base_offset: i64,
    base_ts: i64,
    own: Option<i32>,
) -> Result<KafkaRecord, BatchDecodeError> {
    let mut rec = Rd::new(rec, false);
    let _attrs = rec.i8().map_err(corrupt)?;
    let ts_delta = varlong(&mut rec).map_err(corrupt)?;
    let off_delta = varint(&mut rec).map_err(corrupt)?;
    if own.is_some_and(|own| off_delta != own) {
        return Err(Corrupt("invalid offset delta"));
    }
    let key = var_bytes(&mut rec).map_err(corrupt)?;
    let value = var_bytes(&mut rec).map_err(corrupt)?;
    let hn = varint(&mut rec).map_err(corrupt)?;
    let hn = usize::try_from(hn).map_err(|_| Corrupt("a negative header count"))?;
    if hn > rec.buf.len() / 2 {
        return Err(Corrupt("more headers than their bytes carry"));
    }
    let mut headers = Vec::with_capacity(hn);
    for _ in 0..hn {
        let k = var_bytes(&mut rec).map_err(corrupt)?;
        let k = k.ok_or(Corrupt("a null header key"))?;
        let k = String::from_utf8(k.to_vec());
        let k = k.map_err(|_| Corrupt("a header key that is not UTF-8"))?;
        headers.push((k, var_bytes(&mut rec).map_err(corrupt)?));
    }
    if !rec.buf.is_empty() {
        return Err(Corrupt("bytes after a record's headers"));
    }
    Ok(KafkaRecord {
        offset: base_offset.wrapping_add(off_delta as i64),
        timestamp_ms: base_ts.wrapping_add(ts_delta),
        key,
        value,
        headers,
    })
}

/// Decodes every batch of a Produce partition's record set, refusing the whole set for any
/// damage, trailing bytes, more than `MAX_RECORDS_BYTES` (on the wire or decompressed) or more
/// records than one append takes (`leader0_wire::proto::MAX_EVENTS_PER_BATCH`).
pub fn decode_record_batches(buf: &[u8]) -> Result<Vec<KafkaRecord>, BatchDecodeError> {
    decode_produce(buf).map(|(records, _)| records)
}

pub(super) fn decode_produce(
    mut buf: &[u8],
) -> Result<(Vec<KafkaRecord>, Option<Identity>), BatchDecodeError> {
    let mut producer = None;
    let total = buf.len();
    if buf.is_empty() {
        return Err(Corrupt("empty record set"));
    }
    if buf.len() > MAX_RECORDS_BYTES {
        return Err(BatchDecodeError::TooLarge);
    }
    let (mut budget, mut count) = (
        MAX_RECORDS_BYTES,
        leader0_wire::proto::MAX_EVENTS_PER_BATCH as usize,
    );
    let mut all = Vec::new();
    while !buf.is_empty() {
        let (recs, used, id) = decode_one(buf, budget, count)?;
        if id.is_some() {
            if used != total {
                return Err(BatchDecodeError::Unsupported(
                    "multiple batches with producer identity",
                ));
            }
            producer = id;
        }
        // (what a batch's records take, as the budget counts them: their bytes, or 7 a record)
        let took = recs.iter().map(envelope_len).sum::<usize>();
        budget = budget.checked_sub(took).ok_or(BatchDecodeError::TooLarge)?;
        count -= recs.len();
        all.extend(recs);
        buf = &buf[used..];
    }
    Ok((all, producer))
}

// ---------------------------------------------------------------------------
// The envelope a record is stored in, an owned stream's event payload: version 1, the
// timestamp, the key and the value (nullable), and the headers (keys, nullable values) in the
// order the producer gave them, duplicates kept.

const ENVELOPE_VERSION: u8 = 1;
const NONE_LEN: u32 = u32::MAX;

fn put_env_bytes(b: &mut BytesMut, v: Option<&[u8]>) {
    match v {
        None => b.put_u32(NONE_LEN),
        Some(v) => {
            b.put_u32(v.len() as u32);
            b.put_slice(v);
        }
    }
}

fn env_bytes(r: &mut Rd) -> Result<Option<Bytes>> {
    let n = r.i32()? as u32;
    Ok(match n {
        NONE_LEN => None,
        n => Some(Bytes::copy_from_slice(r.take(n as usize)?)),
    })
}

/// The bytes `encode_envelope` makes of `r`.
pub fn envelope_len(r: &KafkaRecord) -> usize {
    let opt = |v: &Option<Bytes>| 4 + v.as_ref().map_or(0, Bytes::len);
    1 + 8
        + opt(&r.key)
        + opt(&r.value)
        + 4
        + r.headers
            .iter()
            .map(|(k, v)| 4 + k.len() + opt(v))
            .sum::<usize>()
}

pub fn encode_envelope(r: &KafkaRecord) -> Bytes {
    let mut b = BytesMut::with_capacity(envelope_len(r));
    b.put_u8(ENVELOPE_VERSION);
    b.put_i64(r.timestamp_ms);
    put_env_bytes(&mut b, r.key.as_deref());
    put_env_bytes(&mut b, r.value.as_deref());
    b.put_u32(r.headers.len() as u32);
    for (k, v) in &r.headers {
        put_env_bytes(&mut b, Some(k.as_bytes()));
        put_env_bytes(&mut b, v.as_deref());
    }
    b.freeze()
}

// v2 wraps the first record's v1 envelope. The identity and data are
// committed atomically, without consuming another Kafka offset.
const PRODUCER_ENVELOPE: u8 = 2;
pub(super) fn mark(data: &Bytes, id: Identity) -> Bytes {
    let mut b = BytesMut::with_capacity(data.len() + 51);
    b.put_u8(PRODUCER_ENVELOPE);
    b.put_i64(id.id);
    b.put_i16(id.epoch);
    b.put_i32(id.seq);
    b.put_i32(id.count);
    b.put_slice(&id.digest);
    b.put_slice(data);
    b.freeze()
}

pub(super) fn identity(buf: &[u8]) -> Result<(Option<Identity>, &[u8])> {
    let mut r = Rd::new(buf, false);
    let version = r.i8()? as u8;
    if version == ENVELOPE_VERSION {
        return Ok((None, r.buf));
    }
    check(
        version == PRODUCER_ENVELOPE,
        "an envelope of an unknown version",
    )?;
    let id = r.i64()?;
    let epoch = r.i16()?;
    let seq = r.i32()?;
    let count = r.i32()?;
    let valid = id >= 0
        && epoch == 0
        && seq >= 0
        && count > 0
        && count as usize <= leader0_wire::proto::MAX_EVENTS_PER_BATCH as usize;
    check(valid, "invalid producer identity")?;
    let mut digest = [0; 32];
    digest.copy_from_slice(r.take(32)?);
    check(r.i8()? as u8 == ENVELOPE_VERSION, "missing record envelope")?;
    Ok((
        Some(Identity {
            id,
            epoch,
            seq,
            count,
            digest,
        }),
        r.buf,
    ))
}

/// Reads an envelope back (its offset is the event's sequence number, set by the reader).
pub fn decode_envelope(buf: &[u8]) -> Result<KafkaRecord> {
    let mut r = Rd::new(identity(buf)?.1, false);
    let timestamp_ms = r.i64()?;
    let key = env_bytes(&mut r)?;
    let value = env_bytes(&mut r)?;
    let n = r.i32()? as u32 as usize;
    check(n <= r.buf.len() / 8, "more headers than their bytes carry")?;
    let mut headers = Vec::with_capacity(n);
    for _ in 0..n {
        let k = env_bytes(&mut r)?.ok_or(Malformed("a null header key"))?;
        let k = String::from_utf8(k.to_vec());
        let k = k.map_err(|_| Malformed("a header key that is not UTF-8"))?;
        headers.push((k, env_bytes(&mut r)?));
    }
    check(r.buf.is_empty(), "bytes after an envelope")?;
    Ok(KafkaRecord {
        offset: 0,
        timestamp_ms,
        key,
        value,
        headers,
    })
}

#[cfg(kani)]
mod proofs {
    use super::*;

    // The C and assembly a decode calls (zstd's, ring's SHA-256, the CRC's SIMD) are out of
    // Kani's reach: each is stubbed by one that may answer anything (`kani::any`), so the proofs
    // hold whatever they answer. The decompressors' own bounds are the props' (`a_record_set_past_the_bound_is_too_large`).
    fn crc_any(_b: &[u8]) -> u32 {
        kani::any()
    }

    /// A CRC that must not be taken: reaching it fails the proof, and ends the path there, so
    /// Kani does not build the decode past it.
    fn crc_never(_b: &[u8]) -> u32 {
        panic!("a CRC taken of a batch of a refused length")
    }

    fn digest_any(_b: &[u8]) -> [u8; 32] {
        kani::any()
    }

    /// A copy into `Bytes` (its own allocation and pointer tagging, the library's, and the
    /// most of a proof's model): an empty one, of no length the decoder reads again.
    fn copy_none(_b: &[u8]) -> Bytes {
        Bytes::new()
    }

    /// UTF-8 validation (the library's, word at a time): valid or not, either.
    fn utf8_any(_v: Vec<u8>) -> std::result::Result<String, std::string::FromUtf8Error> {
        match kani::any() {
            true => String::from_utf8(vec![]),
            false => String::from_utf8(vec![0xff]),
        }
    }

    /// A record: one, or a refusal (`one_record_never_panics` checks the record's own).
    fn record_any(
        _rec: &[u8],
        _base_offset: i64,
        _base_ts: i64,
        _own: Option<i32>,
    ) -> std::result::Result<KafkaRecord, BatchDecodeError> {
        match kani::any() {
            true => Ok(KafkaRecord {
                offset: 0,
                timestamp_ms: 0,
                key: None,
                value: None,
                headers: vec![],
            }),
            false => Err(Corrupt("")),
        }
    }

    /// Any decompression: the bytes as they are (a codec that changes nothing), or any refusal.
    fn decompress_any(
        codec: i16,
        compressed: &[u8],
        limit: usize,
    ) -> Result<Vec<u8>, BatchDecodeError> {
        match kani::any::<u8>() {
            0 if compressed.len() <= limit => Ok(compressed.to_vec()),
            1 => Err(BatchDecodeError::TooLarge),
            2 => Err(BatchDecodeError::UnsupportedCompression(codec)),
            _ => Err(BatchDecodeError::Corrupt("")),
        }
    }

    // A batch's header never panics, whatever its bytes and whatever the decompressor and
    // the CRC answer, and is accepted only whole, of magic 2 (its records:
    // `one_record_never_panics`; a record set of several: `decode_produce`'s props). 61 bytes:
    // a header and no record. Two harnesses cover it, split on the batch length: the one length
    // 61 bytes hold (`WHOLE`), a constant there so every slice after it is too, and every other.
    // One harness with the length symbolic is 24M clauses, past a hosted runner.

    /// The batch length of a header with no record.
    const WHOLE: i32 = HEADER as i32 - 12;

    fn batch_len(buf: &[u8; HEADER]) -> i32 {
        i32::from_be_bytes([buf[8], buf[9], buf[10], buf[11]])
    }

    /// A header of the whole length: taken only whole, of magic 2.
    #[kani::proof]
    #[kani::unwind(2)]
    #[kani::stub(crc32c::crc32c, crc_any)]
    #[kani::stub(decompress, decompress_any)]
    #[kani::stub(digest, digest_any)]
    #[kani::stub(decode_record, record_any)]
    fn a_batch_header_of_the_whole_length_never_panics_and_is_taken_whole() {
        let mut buf: [u8; HEADER] = kani::any();
        buf[8..12].copy_from_slice(&WHOLE.to_be_bytes());
        let read = decode_one(&buf, MAX_RECORDS_BYTES, 1 << 16);
        kani::cover!(read.is_ok(), "a whole header is taken");
        if let Ok((recs, used, _)) = read {
            assert!(buf[16] == 2 && recs.is_empty() && used == HEADER);
        }
    }

    /// A header of any other length: refused, and before its CRC is taken.
    #[kani::proof]
    #[kani::unwind(2)]
    #[kani::stub(crc32c::crc32c, crc_never)]
    #[kani::stub(decompress, decompress_any)]
    #[kani::stub(digest, digest_any)]
    #[kani::stub(decode_record, record_any)]
    fn a_batch_header_of_any_other_length_is_refused() {
        let buf: [u8; HEADER] = kani::any();
        kani::assume(batch_len(&buf) != WHOLE);
        assert!(decode_one(&buf, MAX_RECORDS_BYTES, 1 << 16).is_err());
    }

    /// A batch's record never panics, and is taken only as exactly its fields, at its own
    /// offset delta in an idempotent batch. (7 bytes: its fields and a header of a 1-byte key.)
    #[kani::proof]
    #[kani::unwind(9)]
    #[kani::stub(bytes::Bytes::copy_from_slice, copy_none)]
    #[kani::stub(std::string::String::from_utf8, utf8_any)]
    fn one_record_never_panics() {
        let buf: [u8; 7] = kani::any();
        let own: Option<i32> = kani::any();
        if let Ok(r) = decode_record(&buf, 0, 0, own) {
            assert!(own.is_none_or(|o| r.offset == o as i64));
            assert!(r.headers.len() <= 1);
        }
    }

    /// A stored envelope's producer identity never panics, and is taken only as epoch 0 with
    /// a record's envelope after it.
    #[kani::proof]
    #[kani::unwind(3)]
    fn an_identity_never_panics() {
        let buf: [u8; 54] = kani::any();
        if let Ok((Some(id), rest)) = identity(&buf) {
            assert!(id.epoch == 0 && id.id >= 0 && id.count > 0);
            assert_eq!(rest.len(), 2);
        }
    }

    /// A stored envelope never panics, and is read only as a version-1 one (22 bytes: too few
    /// for a version 2's identity) of no headers (each takes 8 bytes at least).
    #[kani::proof]
    #[kani::unwind(3)]
    #[kani::stub(bytes::Bytes::copy_from_slice, copy_none)]
    #[kani::stub(std::string::String::from_utf8, utf8_any)]
    fn envelope_never_panics() {
        let buf: [u8; 22] = kani::any();
        if let Ok(r) = decode_envelope(&buf) {
            assert!(buf[0] == ENVELOPE_VERSION && r.headers.is_empty());
        }
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use proptest::prelude::*;

    const CODECS: [Compression; 5] = [
        Compression::None,
        Compression::Gzip,
        Compression::Snappy,
        Compression::Lz4,
        Compression::Zstd,
    ];

    fn opt_bytes() -> impl Strategy<Value = Option<Bytes>> {
        proptest::option::of(proptest::collection::vec(any::<u8>(), 0..64).prop_map(Bytes::from))
    }

    fn record() -> impl Strategy<Value = KafkaRecord> {
        (
            -1_000i64..2_000_000_000_000,
            opt_bytes(),
            opt_bytes(),
            proptest::collection::vec(("[a-z0-9_-]{0,16}", opt_bytes()), 0..4),
        )
            .prop_map(|(timestamp_ms, key, value, headers)| KafkaRecord {
                offset: 0,
                timestamp_ms,
                key,
                value,
                headers,
            })
    }

    fn records(n: std::ops::Range<usize>, base: i64) -> impl Strategy<Value = Vec<KafkaRecord>> {
        proptest::collection::vec(record(), n).prop_map(move |mut v| {
            for (i, r) in v.iter_mut().enumerate() {
                r.offset = base + i as i64;
            }
            v
        })
    }

    /// The fixed bytes a batch's header puts before its records: CRC over everything after.
    fn reseal(b: &mut [u8]) {
        let crc = crc32c::crc32c(&b[21..]);
        b[17..21].copy_from_slice(&crc.to_be_bytes());
    }

    proptest! {
        #[test]
        fn envelope_round_trip(r in record()) {
            let enc = encode_envelope(&r);
            prop_assert_eq!(enc.len(), envelope_len(&r));
            let id = Identity { id: 17, epoch: 0, seq: 3, count: 1, digest: [1; 32] };
            let marked = mark(&enc, id);
            prop_assert_eq!(identity(&marked).unwrap().0, Some(id));
            prop_assert_eq!(decode_envelope(&marked).unwrap(), r.clone());
            for n in 0..52 {
                prop_assert!(identity(&marked[..n]).is_err());
            }
            prop_assert_eq!(decode_envelope(&enc).unwrap(), r);
        }

        /// A batch of every codec reads back record for record, offsets included.
        #[test]
        fn record_batch_round_trip_every_codec(
            base in 0i64..100_000,
            recs in records(1..12, 0),
            codec in proptest::sample::select(CODECS.to_vec()),
        ) {
            let recs: Vec<KafkaRecord> = recs.into_iter().map(|mut r| { r.offset += base; r }).collect();
            let enc = encode_record_batch_with_codec(base, &recs, codec).unwrap();
            prop_assert_eq!(enc[22] & 0x07, codec as u8);
            prop_assert_eq!(decode_record_batches(&enc).unwrap(), recs);
        }

        /// Consecutive batches of different codecs in one record set all read.
        #[test]
        fn consecutive_batches_decode(
            a in records(1..6, 0), b in records(1..6, 0),
            c1 in proptest::sample::select(CODECS.to_vec()),
            c2 in proptest::sample::select(CODECS.to_vec()),
        ) {
            let mut set = encode_record_batch_with_codec(0, &a, c1).unwrap().to_vec();
            set.extend_from_slice(&encode_record_batch_with_codec(0, &b, c2).unwrap());
            prop_assert_eq!(decode_record_batches(&set).unwrap(), [a, b].concat());
        }

        /// Any one byte changed from the magic on is refused (the CRC covers it, or it is the
        /// magic or the CRC itself: the leader epoch before them is Kafka's, outside the CRC,
        /// and read by no one), and so is any cut.
        #[test]
        fn damage_is_refused(
            recs in records(1..6, 0),
            codec in proptest::sample::select(CODECS.to_vec()),
            at in any::<prop::sample::Index>(),
            flip in 1u8..=255,
            cut in any::<prop::sample::Index>(),
        ) {
            let enc = encode_record_batch_with_codec(0, &recs, codec).unwrap().to_vec();
            let mut bad = enc.clone();
            let i = 16 + at.index(enc.len() - 16);
            bad[i] ^= flip;
            prop_assert!(decode_record_batches(&bad).is_err());
            let short = &enc[..cut.index(enc.len())];
            prop_assert!(decode_record_batches(short).is_err());
        }

        /// A compressed payload cut short under a length and a CRC that agree is refused as
        /// corrupt, never read as other records: an lz4 frame cut in its end mark alone still
        /// holds every block, and reads as the records it was.
        #[test]
        fn damaged_payload_under_a_good_crc_is_refused(
            recs in records(1..6, 0),
            codec in proptest::sample::select(CODECS[1..].to_vec()),
            cut in 1usize..4,
        ) {
            let mut b = encode_record_batch_with_codec(0, &recs, codec).unwrap().to_vec();
            b.truncate(b.len() - cut);
            let len = (b.len() - 12) as i32;
            b[8..12].copy_from_slice(&len.to_be_bytes());
            reseal(&mut b);
            match decode_record_batches(&b) {
                Err(BatchDecodeError::Corrupt(_)) => {}
                Ok(got) if codec == Compression::Lz4 => prop_assert_eq!(got, recs),
                other => prop_assert!(false, "{other:?}"),
            }
        }

        #[test]
        fn arbitrary_bytes_never_panic(raw in proptest::collection::vec(any::<u8>(), 0..512)) {
            let _ = decode_record_batches(&raw);
            let _ = decode_envelope(&raw);
        }
    }

    fn one() -> Vec<KafkaRecord> {
        vec![KafkaRecord {
            offset: 0,
            timestamp_ms: 1,
            key: Some(Bytes::from_static(b"k")),
            value: Some(Bytes::from_static(b"v")),
            headers: vec![("h".into(), None), ("h".into(), Some(Bytes::new()))],
        }]
    }

    /// A batch with its header's fields set to `f` and its CRC set again.
    fn with(f: impl Fn(&mut Vec<u8>)) -> Vec<u8> {
        let mut b = encode_record_batch(0, &one()).unwrap().to_vec();
        f(&mut b);
        reseal(&mut b);
        b
    }

    #[test]
    fn refusals_name_their_reason() {
        use BatchDecodeError::*;
        let ok = encode_record_batch(0, &one()).unwrap();
        assert_eq!(decode_record_batches(&ok).unwrap(), one());
        assert!(matches!(decode_record_batches(&[]), Err(Corrupt(_))));
        // codec 5 and up: no such codec
        let b = with(|b| b[22] = 5);
        assert_eq!(decode_record_batches(&b), Err(UnsupportedCompression(5)));
        // control, transactional, idempotent
        let b = with(|b| b[22] |= 0x20);
        assert_eq!(
            decode_record_batches(&b),
            Err(Unsupported("a control batch"))
        );
        let b = with(|b| b[22] |= 0x10);
        assert_eq!(
            decode_record_batches(&b),
            Err(Unsupported("a transactional batch"))
        );
        let b = with(|b| b[43..51].copy_from_slice(&7i64.to_be_bytes()));
        assert!(matches!(decode_record_batches(&b), Err(Corrupt(_))));
        // magic 1, a length below the header, a negative count, a count past the bytes
        assert!(matches!(
            decode_record_batches(&with(|b| b[16] = 1)),
            Err(Corrupt(_))
        ));
        let mut b = ok.to_vec();
        b[8..12].copy_from_slice(&40i32.to_be_bytes());
        assert!(matches!(decode_record_batches(&b), Err(Corrupt(_))));
        let b = with(|b| b[57..61].copy_from_slice(&(-1i32).to_be_bytes()));
        assert!(matches!(decode_record_batches(&b), Err(Corrupt(_))));
        let b = with(|b| b[57..61].copy_from_slice(&1000i32.to_be_bytes()));
        assert!(matches!(decode_record_batches(&b), Err(Corrupt(_))));
        let b = with(|b| b[57..61].copy_from_slice(&i32::MAX.to_be_bytes()));
        assert_eq!(decode_record_batches(&b), Err(TooLarge));
        // trailing bytes after the set's last batch, and after a batch's records
        let mut b = ok.to_vec();
        b.push(0);
        assert!(matches!(decode_record_batches(&b), Err(Corrupt(_))));
        let b = with(|b| {
            b.push(0);
            let len = (b.len() - 12) as i32;
            b[8..12].copy_from_slice(&len.to_be_bytes());
        });
        assert!(matches!(decode_record_batches(&b), Err(Corrupt(_))));
        // one record's fields (`one()`): 62 attributes, 63 time delta, 64 offset delta, 65..69
        // key and value, 69 the header count (zigzag), then the headers
        let corrupt = |b: &[u8], why: &str| match decode_record_batches(b) {
            Err(Corrupt(e)) => assert!(e.contains(why), "{e}: {why}"),
            other => panic!("{other:?}: {why}"),
        };
        // a producer id of none (-1) with an epoch: neither sentinel nor identity
        corrupt(
            &with(|b| b[51..53].copy_from_slice(&0i16.to_be_bytes())),
            "sentinel",
        );
        // an idempotent batch's record at an offset delta not its own
        let b = with(|b| {
            b[43..51].copy_from_slice(&7i64.to_be_bytes());
            b[51..61].copy_from_slice(&[0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
            b[64] = 2;
        });
        corrupt(&b, "offset delta");
        // more headers than the record's bytes carry; fewer than it holds
        corrupt(&with(|b| b[69] = 120), "more headers than");
        corrupt(&with(|b| b[69] = 2), "after a record's headers");
    }

    /// Why: each bound and each check refuses what it is for, by its own reason, at its edge
    /// (a looser bound would refuse the same bytes later, for another reason, or not at all).
    #[test]
    fn each_check_refuses_at_its_own_edge() {
        use BatchDecodeError::*;
        let corrupt = |b: &[u8], why: &str| match decode_record_batches(b) {
            Err(Corrupt(e)) => assert!(e.contains(why), "{e}: {why}"),
            other => panic!("{other:?}: {why}"),
        };
        // a length below the header's, though a header's fields would still read
        let mut b = encode_record_batch(0, &one()).unwrap().to_vec();
        b[8..12].copy_from_slice(&40i32.to_be_bytes());
        corrupt(&b, "below its header");
        // an identity's fields, each wrong alone (7: a producer id; one record, delta 0)
        let idem = |epoch: i16, seq: i32, n: i32, delta: i32| {
            with(|b| {
                b[23..27].copy_from_slice(&delta.to_be_bytes());
                b[43..51].copy_from_slice(&7i64.to_be_bytes());
                b[51..53].copy_from_slice(&epoch.to_be_bytes());
                b[53..57].copy_from_slice(&seq.to_be_bytes());
                b[57..61].copy_from_slice(&n.to_be_bytes());
            })
        };
        assert!(decode_record_batches(&idem(0, 0, 1, 0)).is_ok());
        for (epoch, seq, n, delta) in [(-1, 0, 1, 0), (0, -1, 1, 0), (0, 0, 0, -1), (0, 0, 1, 1)] {
            corrupt(&idem(epoch, seq, n, delta), "invalid producer fields");
        }
        // more records than their bytes carry (7 a record at least)
        corrupt(
            &with(|b| b[57..61].copy_from_slice(&5i32.to_be_bytes())),
            "more records than",
        );
        // more headers than their bytes carry (2 a header at least: `one()` has 6 bytes)
        corrupt(&with(|b| b[69] = 10), "more headers than");
        // a batch of exactly as many records as an append takes
        let ok = encode_record_batch(0, &one()).unwrap();
        assert_eq!(decode_one(&ok, MAX_RECORDS_BYTES, 1).unwrap().0, one());
        assert_eq!(decode_one(&ok, MAX_RECORDS_BYTES, 0), Err(TooLarge));
        // the last offset delta is the records' offsets from the batch's base
        let at = |o| KafkaRecord {
            offset: o,
            ..one()[0].clone()
        };
        let b = encode_record_batch(100, &[at(100), at(101), at(102)]).unwrap();
        assert_eq!(b[23..27], 2i32.to_be_bytes());
    }

    #[test]
    fn records_are_counted_across_a_sets_batches() {
        let empty = |n: usize| -> Vec<KafkaRecord> {
            (0..n)
                .map(|i| KafkaRecord {
                    offset: i as i64,
                    timestamp_ms: 0,
                    key: None,
                    value: None,
                    headers: vec![],
                })
                .collect()
        };
        let set = |a: usize, b: usize| {
            let mut s = encode_record_batch(0, &empty(a)).unwrap().to_vec();
            s.extend_from_slice(&encode_record_batch(0, &empty(b)).unwrap());
            s
        };
        let max = leader0_wire::proto::MAX_EVENTS_PER_BATCH as usize;
        assert_eq!(decode_record_batches(&set(2, max - 2)).unwrap().len(), max);
        assert_eq!(
            decode_record_batches(&set(max / 2, max / 2 + 1)),
            Err(BatchDecodeError::TooLarge)
        );
    }

    #[test]
    fn a_record_set_of_exactly_the_bound_reads() {
        let rec = |n: usize| KafkaRecord {
            offset: 0,
            timestamp_ms: 0,
            key: None,
            value: Some(Bytes::from(vec![0u8; n])),
            headers: vec![],
        };
        let first = encode_record_batch(0, &[rec(MAX_RECORDS_BYTES - 200)]).unwrap();
        let n = MAX_RECORDS_BYTES - 200 + (MAX_RECORDS_BYTES - first.len());
        let b = encode_record_batch(0, &[rec(n)]).unwrap();
        assert_eq!(b.len(), MAX_RECORDS_BYTES);
        assert_eq!(decode_record_batches(&b).unwrap().len(), 1);
    }

    #[test]
    fn decompression_takes_exactly_its_limit() {
        let raw = b"exactly fifty bytes of payload, give or take: 0123".to_vec();
        assert_eq!(raw.len(), 50);
        let snappy = snap::raw::Encoder::new().compress_vec(&raw).unwrap();
        assert_eq!(decompress(2, &snappy, 50).unwrap(), raw);
        assert_eq!(decompress(2, &snappy, 49), Err(BatchDecodeError::TooLarge));
        let gzip = compress(Compression::Gzip, &raw).unwrap();
        assert_eq!(decompress(1, &gzip, 50).unwrap(), raw);
        assert_eq!(decompress(1, &gzip, 49), Err(BatchDecodeError::TooLarge));
        // xerial blocks: each under the limit, together over it
        let mut framed = XERIAL.to_vec();
        framed.extend_from_slice(&1i32.to_be_bytes());
        framed.extend_from_slice(&1i32.to_be_bytes());
        for _ in 0..2 {
            framed.extend_from_slice(&(snappy.len() as i32).to_be_bytes());
            framed.extend_from_slice(&snappy);
        }
        assert_eq!(decompress(2, &framed, 100).unwrap().len(), 100);
        assert_eq!(decompress(2, &framed, 60), Err(BatchDecodeError::TooLarge));
    }

    #[test]
    fn an_identity_is_refused_by_each_of_its_fields() {
        let data = encode_envelope(&one()[0]);
        let id = |id, epoch, seq, count| Identity {
            id,
            epoch,
            seq,
            count,
            digest: [0; 32],
        };
        let max = leader0_wire::proto::MAX_EVENTS_PER_BATCH as i32;
        for good in [id(0, 0, 0, 1), id(7, 0, 9, max)] {
            assert!(identity(&mark(&data, good)).unwrap().0.is_some());
        }
        for bad in [
            id(-1, 0, 0, 1),
            id(0, 1, 0, 1),
            id(0, 0, -1, 1),
            id(0, 0, 0, 0),
            id(0, 0, 0, max + 1),
        ] {
            let e = identity(&mark(&data, bad)).unwrap_err();
            assert_eq!(e.0, "invalid producer identity");
        }
        // an envelope's header count past its bytes (8 a header at least)
        let mut b = BytesMut::new();
        b.put_u8(1);
        b.put_i64(0);
        b.put_u32(NONE_LEN);
        b.put_u32(NONE_LEN);
        b.put_u32(3);
        b.put_slice(&[0; 16]);
        let e = decode_envelope(&b).unwrap_err();
        assert_eq!(e.0, "more headers than their bytes carry");
    }

    #[test]
    fn a_record_set_past_the_bound_is_too_large() {
        use BatchDecodeError::TooLarge;
        assert_eq!(
            decode_record_batches(&vec![0u8; MAX_RECORDS_BYTES + 1]),
            Err(TooLarge)
        );
        // 5 MiB of zeros compresses to little, and decompresses past the bound
        let big = vec![KafkaRecord {
            offset: 0,
            timestamp_ms: 0,
            key: None,
            value: Some(Bytes::from(vec![0u8; 5 << 20])),
            headers: vec![],
        }];
        for codec in [
            Compression::Gzip,
            Compression::Snappy,
            Compression::Lz4,
            Compression::Zstd,
        ] {
            let b = encode_record_batch_with_codec(0, &big, codec).unwrap();
            assert!(b.len() < MAX_RECORDS_BYTES, "{codec:?}");
            assert_eq!(decode_record_batches(&b), Err(TooLarge), "{codec:?}");
        }
        // two batches each under the bound whose records together are over it
        let half = vec![KafkaRecord {
            value: Some(Bytes::from(vec![0u8; 3 << 20])),
            ..big[0].clone()
        }];
        let mut set = encode_record_batch_with_codec(0, &half, Compression::Zstd)
            .unwrap()
            .to_vec();
        set.extend_from_slice(
            &encode_record_batch_with_codec(0, &half, Compression::Zstd).unwrap(),
        );
        assert_eq!(decode_record_batches(&set), Err(TooLarge));
    }

    #[test]
    fn snappy_in_xerial_framing_reads() {
        let raw = b"xerial framed snappy, as the Java client writes it".repeat(3);
        let mut framed = XERIAL.to_vec();
        framed.extend_from_slice(&1i32.to_be_bytes());
        framed.extend_from_slice(&1i32.to_be_bytes());
        for chunk in raw.chunks(50) {
            let c = snap::raw::Encoder::new().compress_vec(chunk).unwrap();
            framed.extend_from_slice(&(c.len() as i32).to_be_bytes());
            framed.extend_from_slice(&c);
        }
        assert_eq!(decompress(2, &framed, 1 << 20).unwrap(), raw);
        assert_eq!(decompress(2, &framed, 10), Err(BatchDecodeError::TooLarge));
        assert!(matches!(
            decompress(2, &framed[..10], 1 << 20),
            Err(BatchDecodeError::Corrupt(_))
        ));
        assert!(matches!(
            decompress(2, &framed[..framed.len() - 1], 1 << 20),
            Err(BatchDecodeError::Corrupt(_))
        ));
        let mut neg = framed[..16].to_vec();
        neg.extend_from_slice(&(-1i32).to_be_bytes());
        assert!(matches!(
            decompress(2, &neg, 1 << 20),
            Err(BatchDecodeError::Corrupt(_))
        ));
    }

    #[test]
    fn damaged_envelopes_are_refused() {
        let r = &one()[0];
        let enc = encode_envelope(r).to_vec();
        let mut v2 = enc.clone();
        v2[0] = 2;
        assert!(decode_envelope(&v2).is_err());
        let mut more = enc.clone();
        more.push(0);
        assert!(decode_envelope(&more).is_err());
        assert!(decode_envelope(&enc[..enc.len() - 1]).is_err());
        // a header count past the bytes, a null header key, a key that is not UTF-8
        let mut b = BytesMut::new();
        b.put_u8(1);
        b.put_i64(0);
        b.put_u32(NONE_LEN);
        b.put_u32(NONE_LEN);
        let base = b.clone();
        b.put_u32(1000);
        assert!(decode_envelope(&b).is_err());
        let mut b = base.clone();
        b.put_u32(1);
        b.put_u32(NONE_LEN);
        b.put_u32(NONE_LEN);
        assert!(decode_envelope(&b).is_err());
        let mut b = base;
        b.put_u32(1);
        b.put_u32(1);
        b.put_u8(0xff);
        b.put_u32(NONE_LEN);
        assert!(decode_envelope(&b).is_err());
    }

    #[test]
    fn varints_refuse_overflow() {
        assert!(
            varlong(&mut Rd::new(
                &[0xff; 9].iter().copied().chain([2]).collect::<Vec<_>>(),
                false
            ))
            .is_err()
        );
        assert!(varlong(&mut Rd::new(&[0x80; 11], false)).is_err());
        let mut b = BytesMut::new();
        put_varlong(&mut b, i64::MIN);
        assert_eq!(varlong(&mut Rd::new(&b, false)).unwrap(), i64::MIN);
        assert!(var_bytes(&mut Rd::new(&[3], false)).is_err(), "length -2");
    }
}
