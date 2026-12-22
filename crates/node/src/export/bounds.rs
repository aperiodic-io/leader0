//! What a file of the table may make the export allocate. A file comes from a store others can
//! write, so no size it declares is taken before it is held against the file and a bound:
//!
//!   Avro     `avro_plain`: every declared length within the file, deflate blocks inflated to
//!            `INFLATED_BYTES` in all; `apache-avro` then reads stored blocks alone
//!   Parquet  `check_pages`: every page header, before the `parquet` crate reads one: its
//!            sizes, its value counts, its encodings and the file's decoded total
//!            (`decoded_bound`); then each row as it is read (`Budget`)

use anyhow::{Context, Result, bail, ensure};
use parquet::basic::{Compression, Type as Physical};
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData};
use parquet::record::{Field, Row};

/// What one decompression may inflate to: a Parquet page, or a whole Avro file's deflated
/// blocks. A page of this node's writer holds two values past its 1 MiB at most, each within a
/// batch's raw bound (`4 * MAX_BATCH_BYTES`): under `2 * MAX_CHUNK`.
pub(super) const INFLATED_BYTES: usize = 2 * crate::archive::MAX_CHUNK as usize;
/// What a Parquet file may decode to, whatever its size: as much as the largest object the
/// export reads (1 GiB)...
pub(super) const FILE_BYTES: u64 = 1 << 30;
/// ... and this many bytes a byte of the file, so a large file keeps its events: a compaction's
/// merge of well compressed ones.
const FILE_RATIO: u64 = 128;
/// What one value of a list or a map is charged besides its bytes, and one of a dictionary's.
const VALUE_BYTES: u64 = 32;
/// What a page is charged besides its bytes: empty pages bound too.
const PAGE_BYTES: u64 = 64;
/// What a row is charged besides its values' bytes, and each of its values.
const ROW_BYTES: u64 = 128;
const FIELD_BYTES: u64 = 8;

/// What a file of `len` bytes may decode to.
pub(super) fn decoded_bound(len: usize) -> u64 {
    FILE_BYTES.max((len as u64).saturating_mul(FILE_RATIO))
}

/// What is left of a bound.
#[derive(Debug)]
pub(super) struct Budget {
    left: u64,
    bound: u64,
}

impl Budget {
    pub(super) fn new(bound: u64) -> Self {
        Budget { left: bound, bound }
    }

    fn take(&mut self, n: u64) -> Result<()> {
        self.left = self.left.checked_sub(n).with_context(|| {
            format!(
                "a Parquet file that decodes past the {} bytes it may",
                self.bound
            )
        })?;
        Ok(())
    }

    /// A row read from a file, charged.
    pub(super) fn row(&mut self, row: &Row) -> Result<()> {
        self.take(ROW_BYTES.saturating_add(row_bytes(row)))
    }
}

fn row_bytes(row: &Row) -> u64 {
    row.get_column_iter()
        .map(|(_, f)| field_bytes(f))
        .fold(0, u64::saturating_add)
}

/// (recursion: a schema's depth, `PARQUET_DEPTH`)
fn field_bytes(f: &Field) -> u64 {
    let bytes = match f {
        Field::Str(s) => s.len() as u64,
        Field::Bytes(b) => b.len() as u64,
        Field::Group(r) => row_bytes(r),
        Field::ListInternal(l) => (l.elements().iter())
            .map(field_bytes)
            .fold(0, u64::saturating_add),
        Field::MapInternal(m) => (m.entries().iter())
            .map(|(k, v)| field_bytes(k).saturating_add(field_bytes(v)))
            .fold(0, u64::saturating_add),
        _ => 0,
    };
    FIELD_BYTES.saturating_add(bytes)
}

/// What one compaction takes of its files' events: half what a file may decode to, so the
/// file it writes is read back.
pub(super) const MERGE_BYTES: u64 = FILE_BYTES / 2;

/// What a file's events are charged as they are read back (`Budget::row`), near enough.
pub(super) fn events_bytes(events: &[super::Row]) -> u64 {
    let text = |s: &str| FIELD_BYTES + s.len() as u64;
    let value = |v: &Option<super::Val>| match v {
        Some(super::Val::Str(s)) => text(s),
        Some(super::Val::List(l)) => FIELD_BYTES + l.iter().map(|s| text(s)).sum::<u64>(),
        Some(super::Val::Map(m)) => {
            FIELD_BYTES
                + (m.iter())
                    .map(|(k, v)| text(k) + v.as_deref().map_or(FIELD_BYTES, text))
                    .sum::<u64>()
        }
        _ => FIELD_BYTES,
    };
    (events.iter())
        .map(|r| {
            ROW_BYTES
                + text(&r.stream)
                + text(&r.writer)
                + 4 * FIELD_BYTES
                + FIELD_BYTES
                + r.key.len() as u64
                + FIELD_BYTES
                + r.payload.len() as u64
                + r.cols.iter().map(value).sum::<u64>()
        })
        .fold(0, u64::saturating_add)
}

// ---- Parquet page headers ----

/// The thrift compact types a page header holds (a bool is its field's type, 1 or 2).
const BOOL: u8 = 1;
const I32: u8 = 5;
const I64: u8 = 6;
const BINARY: u8 = 8;
const STRUCT: u8 = 12;

/// The page types (`PageType`).
const DATA: i32 = 0;
const DICTIONARY: i32 = 2;
const DATA_V2: i32 = 3;

/// A page's header, what the `parquet` crate sizes its work by.
#[derive(Debug, Default, PartialEq, Eq)]
struct PageHeader {
    kind: i32,
    uncompressed: i32,
    compressed: i32,
    values: i32,
    encoding: i32,
}

/// The bytes of a page header as they are read; no allocation (Kani's, `proofs`).
struct Thrift<'a> {
    bytes: &'a [u8],
    at: usize,
}

impl Thrift<'_> {
    fn byte(&mut self) -> Option<u8> {
        let b = *self.bytes.get(self.at)?;
        self.at += 1;
        Some(b)
    }

    fn varint(&mut self) -> Option<u64> {
        let mut v = 0u64;
        for shift in (0..64).step_by(7) {
            let b = self.byte()?;
            v |= u64::from(b & 0x7f) << shift;
            if b & 0x80 == 0 {
                return Some(v);
            }
        }
        None
    }

    fn zigzag(&mut self) -> Option<i64> {
        let v = self.varint()?;
        Some((v >> 1) as i64 ^ -((v & 1) as i64))
    }

    fn i32(&mut self) -> Option<i32> {
        i32::try_from(self.zigzag()?).ok()
    }

    /// The next field of a struct after field `last`, as its id and type: None at its end.
    /// Only the short form, so ids ascend and none is given twice: what this reads of a header
    /// is then what the `parquet` crate reads of it.
    fn field(&mut self, last: u8) -> Option<Option<(u8, u8)>> {
        let head = self.byte()?;
        if head == 0 {
            return Some(None);
        }
        let (delta, ty) = (head >> 4, head & 0x0f);
        if delta == 0 || ty == 0 {
            return None;
        }
        // (a bool's two types are its values)
        Some(Some((
            last.checked_add(delta)?,
            if ty == 2 { BOOL } else { ty },
        )))
    }

    /// A `Statistics`, passed over: its fields by their types.
    fn statistics(&mut self) -> Option<()> {
        let mut last = 0;
        while let Some((id, ty)) = self.field(last)? {
            last = id;
            match (id, ty) {
                (1 | 2 | 5 | 6, BINARY) => {
                    let n = usize::try_from(self.varint()?).ok()?;
                    self.at = self.at.checked_add(n).filter(|&a| a <= self.bytes.len())?;
                }
                (3 | 4 | 9, I64) => {
                    self.varint()?;
                }
                (7 | 8, BOOL) => {}
                _ => return None,
            }
        }
        Some(())
    }

    /// A data, dictionary or data-v2 page's own header (`kind`), into `h`.
    fn sub_header(&mut self, kind: i32, h: &mut PageHeader) -> Option<()> {
        let mut last = 0;
        let mut seen = 0u16;
        while let Some((id, ty)) = self.field(last)? {
            last = id;
            match (kind, id, ty) {
                (_, 1, I32) => h.values = self.i32()?,
                (DATA | DICTIONARY, 2, I32) | (DATA_V2, 4, I32) => h.encoding = self.i32()?,
                // (the levels' encodings: RLE or BIT_PACKED, which allocate nothing)
                (DATA, 3 | 4, I32) => matches!(self.i32()?, 3 | 4).then_some(())?,
                (DICTIONARY, 3, BOOL) => {}
                (DATA, 5, STRUCT) | (DATA_V2, 8, STRUCT) => self.statistics()?,
                (DATA_V2, 2 | 3 | 5 | 6, I32) => {
                    (self.i32()? >= 0).then_some(())?;
                }
                (DATA_V2, 7, BOOL) => {}
                _ => return None,
            }
            seen |= 1u16.checked_shl(u32::from(id))?;
        }
        // (its value count and its encoding)
        let encoding = if kind == DATA_V2 { 4 } else { 2 };
        (seen & (1 << 1 | 1 << encoding) == (1 << 1 | 1 << encoding)).then_some(())
    }
}

/// The page header `bytes` begin with, and its length: a data page's or a dictionary's, as any
/// writer puts one. Anything else is refused.
fn page_header(bytes: &[u8]) -> Option<(PageHeader, usize)> {
    let mut t = Thrift { bytes, at: 0 };
    let mut h = PageHeader::default();
    let mut last = 0;
    let mut seen = 0u16;
    while let Some((id, ty)) = t.field(last)? {
        last = id;
        match (id, ty) {
            (1, I32) => h.kind = t.i32()?,
            (2, I32) => h.uncompressed = t.i32()?,
            (3, I32) => h.compressed = t.i32()?,
            (4, I32) => {
                t.i32()?;
            }
            (5, STRUCT) if h.kind == DATA => t.sub_header(DATA, &mut h)?,
            (7, STRUCT) if h.kind == DICTIONARY => t.sub_header(DICTIONARY, &mut h)?,
            (8, STRUCT) if h.kind == DATA_V2 => t.sub_header(DATA_V2, &mut h)?,
            _ => return None,
        }
        seen |= 1u16.checked_shl(u32::from(id))?;
    }
    let own = match h.kind {
        DATA => 5,
        DICTIONARY => 7,
        DATA_V2 => 8,
        _ => return None,
    };
    let needed = 1 << 1 | 1 << 2 | 1 << 3 | 1 << own;
    (seen & needed == needed).then_some((h, t.at))
}

/// The longest of the `values` byte strings a dictionary page holds (PLAIN: each a length of 4
/// bytes, then its bytes).
fn longest(mut page: &[u8], values: u32) -> Option<u64> {
    let mut longest = 0;
    for _ in 0..values {
        let (n, rest) = page.split_first_chunk::<4>()?;
        let n = u32::from_le_bytes(*n) as usize;
        page = rest.get(n..)?;
        longest = longest.max(n as u64);
    }
    Some(longest)
}

/// Every page of every column chunk of `file`, by its header alone (a dictionary of a list's
/// or a map's strings also inflated, within its bound), before the `parquet` crate reads one:
/// a page that inflates past `page` bytes, or a file whose pages decode past `budget`, is
/// refused. The crate allocates what a header declares, so nothing is left to it unchecked.
pub(super) fn check_pages(
    file: &[u8],
    meta: &ParquetMetaData,
    page: usize,
    budget: &mut Budget,
) -> Result<()> {
    for group in meta.row_groups() {
        for column in group.columns() {
            check_chunk(file, column, page, budget)
                .with_context(|| format!("column {}", column.column_path().string()))?;
        }
    }
    Ok(())
}

fn check_chunk(
    file: &[u8],
    column: &ColumnChunkMetaData,
    page: usize,
    budget: &mut Budget,
) -> Result<()> {
    let start = column
        .dictionary_page_offset()
        .unwrap_or_else(|| column.data_page_offset());
    let mut chunk = usize::try_from(start)
        .ok()
        .zip(usize::try_from(column.compressed_size()).ok())
        .and_then(|(start, len)| file.get(start..start.checked_add(len)?))
        .context("a column chunk outside the file")?;
    let repeated = column.column_descr().max_rep_level() > 0;
    // (what a value of the dictionary takes at least, in its page)
    let width = match column.column_type() {
        Physical::BYTE_ARRAY | Physical::INT32 | Physical::FLOAT => 4,
        Physical::INT64 | Physical::DOUBLE => 8,
        Physical::INT96 => 12,
        Physical::BOOLEAN | Physical::FIXED_LEN_BYTE_ARRAY => 1,
    };
    let mut entry = width;
    while !chunk.is_empty() {
        let (h, len) = page_header(chunk).context("a page header this node does not read")?;
        let rest = &chunk[len..];
        let compressed = usize::try_from(h.compressed)
            .ok()
            .filter(|&n| n <= rest.len())
            .context("a page longer than what is left of its column chunk")?;
        let (body, rest) = rest.split_at(compressed);
        let uncompressed = usize::try_from(h.uncompressed)
            .ok()
            .filter(|&n| n <= page)
            .with_context(|| {
                format!(
                    "a page that says it inflates to {} bytes, past the {page} it may",
                    h.uncompressed
                )
            })?;
        budget.take(PAGE_BYTES + uncompressed as u64)?;
        let values = u32::try_from(h.values).context("a page of a negative count of values")?;
        // (PLAIN, PLAIN_DICTIONARY, RLE, BIT_PACKED, RLE_DICTIONARY: the delta encodings
        // size buffers by counts inside the page)
        ensure!(
            matches!(h.encoding, 0 | 2 | 3 | 4 | 8),
            "a page of encoding {}, which this node does not read",
            h.encoding
        );
        if h.kind == DICTIONARY {
            ensure!(
                u64::from(values) * width <= uncompressed as u64,
                "a dictionary page of {uncompressed} bytes that says it holds {values} values"
            );
            budget.take(u64::from(values) * VALUE_BYTES)?;
            if repeated && column.column_type() == Physical::BYTE_ARRAY {
                let inflated = match column.compression() {
                    Compression::UNCOMPRESSED => body.to_vec(),
                    Compression::ZSTD(_) => crate::proto::zstd_decompress(body, uncompressed)?,
                    other => bail!("a page compressed by {other}, which this node does not read"),
                };
                entry = longest(&inflated, values).context("a damaged dictionary page")?;
            }
        } else if repeated {
            // (a list's values are built into one row: each may repeat the dictionary's
            // longest)
            let each = match h.encoding {
                2 | 8 => VALUE_BYTES.saturating_add(entry),
                _ => VALUE_BYTES,
            };
            budget.take(u64::from(values).saturating_mul(each))?;
        }
        chunk = rest;
    }
    Ok(())
}

// ---- Avro object container files ----

/// A `long` as Avro writes it (a zigzag varint), taken from `b`.
fn long(b: &mut &[u8]) -> Option<i64> {
    let mut t = Thrift { bytes: b, at: 0 };
    let v = t.zigzag()?;
    *b = &b[t.at..];
    Some(v)
}

/// A length and as many bytes, taken from `b`: no more than are there.
fn sized<'a>(b: &mut &'a [u8]) -> Option<&'a [u8]> {
    let n = usize::try_from(long(b)?).ok()?;
    let (x, rest) = b.split_at_checked(n)?;
    *b = rest;
    Some(x)
}

fn put_long(out: &mut Vec<u8>, v: i64) {
    let mut v = ((v << 1) ^ (v >> 63)) as u64;
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn put_sized(out: &mut Vec<u8>, b: &[u8]) {
    put_long(out, b.len() as i64);
    out.extend_from_slice(b);
}

/// The Avro file `file` with its blocks stored, deflated ones inflated to `cap` bytes in all:
/// what `apache-avro` is handed. It takes a length at its word (it allocates a block, or a
/// header's value, to 512 MiB before it reads it) and inflates each block to as much again, so
/// every length is held here against the file, and every block against the cap. A block holds
/// no more values than bytes.
pub(super) fn avro_plain(file: &[u8], cap: usize) -> Result<Vec<u8>> {
    const CUT: &str = "an Avro file cut short, or one that declares more bytes than it has";
    let mut b = file
        .strip_prefix(b"Obj\x01")
        .context("not an Avro object container file")?;
    let mut meta: Vec<(&[u8], &[u8])> = vec![];
    loop {
        let mut n = long(&mut b).context(CUT)?;
        if n == 0 {
            break;
        }
        // (a negative count is followed by the block's length in bytes)
        if n < 0 {
            long(&mut b).context(CUT)?;
            n = n.checked_neg().context(CUT)?;
        }
        for _ in 0..n {
            meta.push((sized(&mut b).context(CUT)?, sized(&mut b).context(CUT)?));
        }
    }
    let codecs: Vec<&[u8]> = (meta.iter())
        .filter(|(k, _)| *k == b"avro.codec")
        .map(|(_, v)| *v)
        .collect();
    let deflate = match codecs[..] {
        [] | [b"null"] => false,
        [b"deflate"] => true,
        _ => bail!("an Avro codec this node does not read: null or deflate, named once"),
    };
    let (sync, mut b) = b.split_first_chunk::<16>().context(CUT)?;
    let mut out = b"Obj\x01".to_vec();
    meta.retain(|(k, _)| *k != b"avro.codec");
    if !meta.is_empty() {
        put_long(&mut out, meta.len() as i64);
        for (k, v) in meta {
            put_sized(&mut out, k);
            put_sized(&mut out, v);
        }
    }
    put_long(&mut out, 0);
    out.extend_from_slice(sync);
    let mut inflated = 0;
    while !b.is_empty() {
        let values = long(&mut b).context(CUT)?;
        let block = sized(&mut b).context(CUT)?;
        let (mark, rest) = b.split_first_chunk::<16>().context(CUT)?;
        ensure!(mark == sync, "an Avro block without the file's sync marker");
        b = rest;
        let stored = if deflate {
            let plain = miniz_oxide::inflate::decompress_to_vec_with_limit(block, cap - inflated)
                .map_err(|e| match e.status {
                miniz_oxide::inflate::TINFLStatus::HasMoreOutput => anyhow::anyhow!(
                    "an Avro file whose blocks inflate past the {cap} bytes they may"
                ),
                status => anyhow::anyhow!("a damaged deflated Avro block: {status:?}"),
            })?;
            inflated += plain.len();
            std::borrow::Cow::Owned(plain)
        } else {
            std::borrow::Cow::Borrowed(block)
        };
        ensure!(
            usize::try_from(values).is_ok_and(|n| n <= stored.len()),
            "an Avro block of {} bytes that says it holds {values} values",
            stored.len()
        );
        put_long(&mut out, values);
        put_sized(&mut out, &stored);
        out.extend_from_slice(sync);
    }
    Ok(out)
}

#[cfg(test)]
mod props {
    use super::super::iceberg::{ManifestFileAvro, read_manifest_list_bytes};
    use super::super::{
        Column, Kind, Limits, Row, Source, Val, live_files, live_files_iceberg,
        parquet_rows_within, rows_of, scan, un_uri, write_rows,
    };
    use super::*;
    use crate::node::{LocalNode, NodeConfig, StreamConfig};
    use crate::proto::{Batch, LogId};
    use apache_avro::{Codec, DeflateSettings, Schema, Writer};
    use bytes::Bytes;
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use proptest::prelude::*;
    use std::sync::atomic::Ordering::Relaxed;

    fn entry(path: String) -> ManifestFileAvro {
        ManifestFileAvro {
            manifest_path: path,
            manifest_length: 1,
            partition_spec_id: 0,
            content: 0,
            sequence_number: 1,
            min_sequence_number: 1,
            added_snapshot_id: 1,
            added_files_count: 1,
            existing_files_count: 0,
            deleted_files_count: 0,
            added_rows_count: 1,
            existing_rows_count: 0,
            deleted_rows_count: 0,
            partitions: None,
            key_metadata: None,
        }
    }

    /// A manifest list of `n` entries of one path of `len` bytes, its blocks deflated.
    fn deflated(n: usize, len: usize) -> Vec<u8> {
        let schema = Schema::parse_str(super::super::iceberg::MANIFEST_LIST_SCHEMA).unwrap();
        let codec = Codec::Deflate(DeflateSettings::default());
        let mut w = Writer::with_codec(&schema, Vec::new(), codec).unwrap();
        let v = apache_avro::to_value(entry("a".repeat(len))).unwrap();
        let v = v.resolve(&schema).unwrap();
        for _ in 0..n {
            w.append_value_ref(&v).unwrap();
        }
        w.into_inner().unwrap()
    }

    /// Why: a deflated block of a few hundred kilobytes inflated to whatever `apache-avro`
    /// takes, 512 MiB a block, and a file's blocks to their sum.
    #[test]
    fn a_manifest_list_that_inflates_past_its_bound_is_refused() {
        let file = deflated(200, 1 << 20);
        assert!(file.len() < 1 << 20, "{}", file.len());
        let err = read_manifest_list_bytes(&file).unwrap_err();
        assert!(format!("{err:#}").contains("past"), "{err:#}");
    }

    fn varint(f: &mut Vec<u8>, mut v: u64) {
        while v >= 0x80 {
            f.push(v as u8 | 0x80);
            v >>= 7;
        }
        f.push(v as u8);
    }

    /// A thrift compact i32 or i64 field, `delta` past the one before.
    fn int(f: &mut Vec<u8>, delta: u8, ty: u8, v: i64) {
        f.push(delta << 4 | ty);
        varint(f, ((v << 1) ^ (v >> 63)) as u64);
    }

    /// A page header: `kind` 0 a data page, 2 a dictionary page, of `values` values.
    fn page(kind: i64, uncompressed: i64, compressed: i64, values: i64) -> Vec<u8> {
        let mut f = vec![];
        int(&mut f, 1, 5, kind);
        int(&mut f, 1, 5, uncompressed);
        int(&mut f, 1, 5, compressed);
        f.push(if kind == 2 { 0x4c } else { 0x2c });
        int(&mut f, 1, 5, values);
        int(&mut f, 1, 5, 0); // PLAIN
        if kind != 2 {
            int(&mut f, 1, 5, 3);
            int(&mut f, 1, 5, 3);
        }
        f.extend([0, 0]);
        f
    }

    /// A Parquet file of one required string column, `rows` rows, its chunk `pages`; the first
    /// page a dictionary page where `dictionary`.
    fn parquet(pages: &[u8], rows: i64, dictionary: bool) -> Bytes {
        chunked(pages, rows, dictionary, Chunk::default())
    }

    /// What of `parquet`'s column a test says otherwise.
    #[derive(Clone, Copy)]
    struct Chunk {
        /// 0 required, 2 repeated.
        repetition: i64,
        /// 0 uncompressed, 2 gzip, 6 zstd.
        codec: i64,
        /// The chunk's length, if not its pages'.
        len: Option<i64>,
    }

    impl Default for Chunk {
        fn default() -> Self {
            Chunk {
                repetition: 0,
                codec: 6,
                len: None,
            }
        }
    }

    fn chunked(pages: &[u8], rows: i64, dictionary: bool, c: Chunk) -> Bytes {
        let mut file = b"PAR1".to_vec();
        file.extend(pages);
        let mut f = vec![];
        int(&mut f, 1, 5, 1);
        f.extend([0x19, 0x2c]); // the schema: a root and a leaf
        f.extend([0x48, 1, b'r']);
        int(&mut f, 1, 5, 1);
        f.push(0);
        int(&mut f, 1, 5, 6); // BYTE_ARRAY
        int(&mut f, 2, 5, c.repetition);
        f.extend([0x18, 1, b'c', 0]);
        int(&mut f, 1, 6, rows);
        f.extend([0x19, 0x1c]); // one row group
        f.extend([0x19, 0x1c]); // one column chunk
        int(&mut f, 2, 6, 4);
        f.push(0x1c); // its metadata
        int(&mut f, 1, 5, 6);
        f.extend([0x19, 0x15, 0x00]); // encodings
        f.extend([0x19, 0x18, 1, b'c']); // path
        int(&mut f, 1, 5, c.codec);
        int(&mut f, 1, 6, rows);
        int(&mut f, 1, 6, pages.len() as i64);
        int(&mut f, 1, 6, c.len.unwrap_or(pages.len() as i64));
        int(&mut f, 2, 6, 4); // data_page_offset
        if dictionary {
            int(&mut f, 2, 6, 4);
        }
        f.extend([0, 0]);
        int(&mut f, 1, 6, pages.len() as i64);
        int(&mut f, 1, 6, rows);
        f.extend([0, 0]);
        let len = f.len() as u32;
        file.extend(f);
        file.extend(len.to_le_bytes());
        file.extend(b"PAR1");
        file.into()
    }

    fn refused(file: Bytes, why: &str) {
        let err = rows_of(file).unwrap_err();
        assert!(format!("{err:#}").contains(why), "{err:#}");
    }

    /// Why: the `parquet` crate allocates a page's declared `uncompressed_page_size` before it
    /// decompresses a byte: a file of a hundred bytes asked for 2 GiB.
    #[test]
    fn a_page_that_says_it_inflates_to_gigabytes_is_refused() {
        let body = zstd_frame(b"\x01\0\0\0x");
        let mut pages = page(0, i64::from(i32::MAX), body.len() as i64, 1);
        pages.extend(&body);
        refused(parquet(&pages, 1, false), "past");
    }

    /// Why: a dictionary page's `num_values` sizes the dictionary before a value is decoded:
    /// 2^31 of them took 64 GB, an abort.
    #[test]
    fn a_dictionary_that_says_it_holds_billions_of_values_is_refused() {
        let body = zstd_frame(b"\x01\0\0\0x");
        let mut pages = page(2, 5, body.len() as i64, i64::from(i32::MAX));
        pages.extend(&body);
        refused(parquet(&pages, 1, true), "values");
    }

    /// (a zstd frame of one raw block: what `uncompressed` under 128 KiB compresses to here)
    fn zstd_frame(raw: &[u8]) -> Vec<u8> {
        let mut f = vec![0x28, 0xb5, 0x2f, 0xfd, 0x20, raw.len() as u8];
        let head = 1 | (raw.len() as u32) << 3;
        f.extend(&head.to_le_bytes()[..3]);
        f.extend(raw);
        f
    }

    /// The page `header` and its `body`.
    fn with(mut header: Vec<u8>, body: &[u8]) -> Vec<u8> {
        header.extend(body);
        header
    }

    /// Why: a header's lie in any of its sizes is refused by name before the crate acts on it.
    #[test]
    fn a_page_whose_header_lies_is_refused() {
        let body = zstd_frame(b"\x01\0\0\0x");
        let n = body.len() as i64;
        let max = i64::from(i32::MAX);
        let one = |h| parquet(&with(h, &body), 1, false);
        // (the file as this helper makes it is read by the walk, and fails only past it)
        assert!(check(&one(page(0, 5, n, 1))).is_ok());
        refused(one(page(0, 5, max, 1)), "longer than what is left");
        refused(one(page(0, 5, -1, 1)), "longer than what is left");
        refused(one(page(0, -1, n, 1)), "past");
        refused(one(page(0, 5, n, -1)), "negative count");
        refused(one(page(1, 5, n, 1)), "page header");
        refused(one(vec![0x15]), "page header");
        let mut delta = page(0, 5, n, 1);
        let at = delta.len() - 8;
        assert_eq!(delta[at..at + 2], [0x15, 0x00], "the encoding");
        delta[at + 1] = 10; // DELTA_BINARY_PACKED
        refused(one(delta), "encoding 5");
        let dictionary = |values, c| {
            let pages = with(page(2, 5, n, values), &body);
            chunked(&pages, 1, true, c)
        };
        refused(dictionary(2, Chunk::default()), "values");
        let repeated = Chunk {
            repetition: 2,
            ..Default::default()
        };
        assert!(check(&dictionary(1, repeated)).is_ok());
        let gzip = Chunk {
            codec: 2,
            ..repeated
        };
        assert!(check(&dictionary(1, gzip)).is_err());
        // (a stored dictionary page, read as it is: its string's length past its end)
        let stored = Chunk {
            codec: 0,
            ..repeated
        };
        let pages = with(page(2, 5, 5, 1), b"\x09\0\0\0x");
        let err = check(&chunked(&pages, 1, true, stored)).unwrap_err();
        assert!(format!("{err:#}").contains("damaged dictionary"), "{err:#}");
        for len in [-1, max] {
            let c = Chunk {
                len: Some(len),
                ..Default::default()
            };
            let file = chunked(&with(page(0, 5, n, 1), &body), 1, false, c);
            assert!(check(&file).is_err());
        }
    }

    /// `check_pages` on `file` under the bounds the export reads with.
    fn check(file: &Bytes) -> anyhow::Result<()> {
        let r = SerializedFileReader::new(file.clone())?;
        let mut budget = Budget::new(decoded_bound(file.len()));
        check_pages(file, r.metadata(), INFLATED_BYTES, &mut budget)
    }

    fn row(payload: Vec<u8>, cols: Vec<Option<Val>>) -> Row {
        Row {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
            seq: 1,
            event_time_us: 1,
            accept_ms: 1,
            key: b"k".to_vec(),
            payload,
            cols,
            messages: vec![],
        }
    }

    /// A list, a map, a string and a number column (a list is a build's kind's).
    fn columns() -> Vec<Column> {
        [
            ("l", Kind::List),
            ("m", Kind::Map),
            ("s", Kind::String),
            ("n", Kind::Long),
        ]
        .map(|(name, kind)| Column {
            name: name.into(),
            from: Source::Json(format!("/{name}")),
            kind,
        })
        .into()
    }

    fn within(file: &[u8], page: usize, decoded: u64) -> anyhow::Result<usize> {
        let file = Bytes::copy_from_slice(file);
        let limits = Limits { page, decoded };
        Ok(parquet_rows_within(file, limits, Ok)?.len())
    }

    /// Why: a bound on a page is none on a file of many, nor on values a dictionary repeats:
    /// 2000 rows of one 1 MiB payload are 2 GB from a file of a few kilobytes.
    #[test]
    fn a_file_that_decodes_past_its_bound_is_refused() {
        let cols = columns();
        let repeated = |n| {
            let rows = vec![row(vec![7; 10_000], vec![]); n];
            write_rows(&rows, &[], 1).unwrap()
        };
        let file = repeated(100);
        assert!(file.len() < 4_000, "{}", file.len());
        assert_eq!(within(&file, 1 << 20, 2 << 20).unwrap(), 100);
        // (its pages are small: the rows alone are past it)
        let err = within(&file, 1 << 20, 500_000).unwrap_err();
        assert!(format!("{err:#}").contains("decodes past"), "{err:#}");
        // (and a page past its own bound, or pages past the file's)
        assert!(within(&file, 100, 2 << 20).is_err());
        assert!(within(&file, 1 << 20, 100).is_err());
        // (a list repeating one long string: built whole into its row, so bounded by its
        // pages' headers, before a row is)
        let long = "x".repeat(10_000);
        let one = row(
            vec![],
            vec![Some(Val::List(vec![long; 1000])), None, None, None],
        );
        let file = write_rows(std::slice::from_ref(&one), &cols, 1).unwrap();
        assert!(file.len() < 4_000, "{}", file.len());
        assert_eq!(within(&file, 1 << 20, 20 << 20).unwrap(), 1);
        let r = SerializedFileReader::new(Bytes::from(file.clone())).unwrap();
        let mut budget = Budget::new(5 << 20);
        let err = check_pages(&file, r.metadata(), 1 << 20, &mut budget).unwrap_err();
        assert!(format!("{err:#}").contains("decodes past"), "{err:#}");
        assert_eq!(decoded_bound(10), FILE_BYTES);
        assert_eq!(decoded_bound(1 << 30), 128 << 30);
    }

    /// Why: the bounds must take every file this node writes, its largest values too: two of a
    /// batch's raw bound, and a long list.
    #[test]
    fn the_largest_values_this_node_writes_are_read_back() {
        let big = vec![7; 4 * crate::proto::MAX_BATCH_BYTES - 1024];
        let list = Some(Val::List(vec![String::new(); 1 << 20]));
        let rows = vec![
            row(big.clone(), vec![list, None, None, None]),
            row(big, vec![None, None, None, None]),
        ];
        let file = write_rows(&rows, &columns(), 1).unwrap();
        assert_eq!(rows_of(file.into()).unwrap(), rows);
    }

    /// Why: an error says which file, or an operator of a table of thousands finds it by hand.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refused_file_is_named() {
        let (node, _data, table, url) = node("delta").await;
        append(&node, 0).await;
        let paths = live_files(&url).await.unwrap();
        let name = paths[0].rsplit_once('/').unwrap().1.to_string();
        let file = table.path().join(un_uri(&paths[0]).unwrap());
        let body = zstd_frame(b"\x01\0\0\0x");
        let pages = with(page(0, i64::from(i32::MAX), body.len() as i64, 1), &body);
        std::fs::write(file, parquet(&pages, 1, false)).unwrap();
        let err = format!("{:#}", scan(&url).await.unwrap_err());
        assert!(err.contains(&name) && err.contains("past"), "{err}");
    }

    /// Why: a compaction holds its files' events and writes them as one, which the node must
    /// read back: files past what one may hold are left as they are.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_compaction_takes_no_more_than_a_file_may_hold() {
        for format in ["delta", "iceberg"] {
            let (node, _data, _table, url) = node(format).await;
            let x = node.exporter.as_ref().unwrap();
            let live = async || match format {
                "delta" => live_files(&url).await.unwrap().len(),
                _ => live_files_iceberg(&url).await.unwrap().len(),
            };
            // (each file's one event is charged a few hundred bytes: none fits, then one)
            for (seq, limit) in [(0, 1), (1, 1), (2, 1)] {
                x.merge_bytes.store(limit, Relaxed);
                append(&node, seq).await;
            }
            assert_eq!(live().await, 3, "{format}: nothing fits");
            let one = events_bytes(&[row(b"x".to_vec(), vec![])]);
            x.merge_bytes.store(2 * one + 100, Relaxed);
            node.export_pass_at(crate::store::now_ms()).await.unwrap();
            assert_eq!(live().await, 2, "{format}: two of three merged");
            x.merge_bytes.store(MERGE_BYTES, Relaxed);
            node.export_pass_at(crate::store::now_ms()).await.unwrap();
            assert_eq!(live().await, 1, "{format}");
        }
    }

    /// Why: what a merge counts must be what reading its file then counts, or it writes a
    /// file it cannot read.
    #[test]
    fn a_merge_counts_no_less_than_reading_its_file_does() {
        let rows = vec![
            row(
                vec![1; 100],
                vec![
                    Some(Val::List(vec!["ab".into(), "".into()])),
                    Some(Val::Map(vec![
                        ("k".into(), Some("v".into())),
                        ("n".into(), None),
                    ])),
                    Some(Val::Str("s".into())),
                    Some(Val::Long(1)),
                ],
            ),
            row(vec![], vec![None, None, None, Some(Val::Double(1.0))]),
        ];
        let file = write_rows(&rows, &columns()[..3], 1).unwrap();
        let mut read = Budget::new(1 << 20);
        let file = Bytes::from(file);
        let limits = Limits {
            page: 1 << 20,
            decoded: 1 << 20,
        };
        parquet_rows_within(file, limits, |r| read.row(&r)).unwrap();
        assert!(events_bytes(&rows) >= (1 << 20) - read.left);
    }

    /// A node of one exported stream, its table of `format`, compacting two files.
    async fn node(
        format: &str,
    ) -> (
        std::sync::Arc<LocalNode>,
        tempfile::TempDir,
        tempfile::TempDir,
        String,
    ) {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let url = format!("file://{}", table.path().display());
        let mut c = NodeConfig::single(0, "a", data.path().into(), "tok".into());
        let x = serde_json::json!({
            "url": url, "format": format, "max_delay_ms": 0, "interval_ms": 60_000,
            "compact_files": 2,
        });
        c.export = Some(serde_json::from_value(x).unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        c.streams.insert("s".into(), class);
        (LocalNode::open(c).await.unwrap(), data, table, url)
    }

    async fn append(node: &std::sync::Arc<LocalNode>, seq: u64) {
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, seq, &[(seq + 1, b"x")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
    }

    // ---- Avro ----

    /// Why: `apache-avro` reserves an array's declared count before it reads an item, so
    /// arrays one inside another stack their reservations, each to its limit, from a few
    /// bytes. No manifest nests them.
    #[test]
    fn an_avro_schema_of_arrays_in_arrays_is_refused() {
        for schema in [
            r#"{"type":"array","items":{"type":"array","items":"long"}}"#,
            r#"{"type":"array","items":{"type":"record","name":"r","fields":
                [{"name":"m","type":["null",{"type":"map","values":"long"}]}]}}"#,
            r#"{"type":"map","values":{"type":"array","items":"long"}}"#,
        ] {
            let schema = format!(
                r#"{{"type":"record","name":"o","fields":[{{"name":"a","type":{schema}}}]}}"#
            );
            let file = avro(&[("avro.schema", schema.as_bytes())], &[]);
            let err = read_manifest_list_bytes(&file).unwrap_err();
            assert!(format!("{err:#}").contains("inside another"), "{err:#}");
        }
    }

    /// An Avro file of the metadata `meta` and the blocks (their value counts and bytes).
    fn avro(meta: &[(&str, &[u8])], blocks: &[(i64, &[u8])]) -> Vec<u8> {
        let mut f = b"Obj\x01".to_vec();
        if !meta.is_empty() {
            put_long(&mut f, meta.len() as i64);
            for (k, v) in meta {
                put_sized(&mut f, k.as_bytes());
                put_sized(&mut f, v);
            }
        }
        put_long(&mut f, 0);
        f.extend([9; 16]);
        for (n, b) in blocks {
            put_long(&mut f, *n);
            put_sized(&mut f, b);
            f.extend([9; 16]);
        }
        f
    }

    fn not(file: &[u8], why: &str) {
        let err = avro_plain(file, 100).unwrap_err();
        assert!(format!("{err:#}").contains(why), "{err:#}");
    }

    /// Why: `apache-avro` allocates each length it reads before the bytes it is for, and each
    /// deflated block to 512 MiB.
    #[test]
    fn an_avro_file_that_declares_more_than_it_has_is_refused() {
        let deflated = |raw: &[u8]| miniz_oxide::deflate::compress_to_vec(raw, 6);
        let codec: &[(&str, &[u8])] = &[("avro.codec", b"deflate")];
        let block = deflated(&[1; 60]);
        let good = avro(codec, &[(1, &block)]);
        assert_eq!(avro_plain(&good, 100).unwrap(), avro(&[], &[(1, &[1; 60])]));
        // (two blocks, each within the bound, past it together)
        not(&avro(codec, &[(1, &block), (1, &block)]), "past the 100");
        not(&avro(codec, &[(1, b"\xff\xff")]), "damaged deflated");
        not(&avro(codec, &[(61, &block)]), "says it holds 61");
        not(&avro(&[], &[(-1, b"x")]), "says it holds -1");
        for c in [b"zstandard".as_slice(), b"snappy"] {
            not(&avro(&[("avro.codec", c)], &[]), "codec");
        }
        let twice: &[(&str, &[u8])] = &[("avro.codec", b"null"), ("avro.codec", b"deflate")];
        not(&avro(twice, &[]), "codec");
        not(b"Obj\x02", "not an Avro");
        // (a block, a key and a map of 500 MB in a file of bytes)
        let mut huge = avro(&[], &[]);
        put_long(&mut huge, 1);
        put_long(&mut huge, 500 << 20);
        not(&huge, "declares more");
        let mut key = b"Obj\x01\x02".to_vec();
        put_long(&mut key, 500 << 20);
        not(&key, "declares more");
        let mut map = b"Obj\x01".to_vec();
        put_long(&mut map, 500 << 20);
        not(&map, "declares more");
        let mut marker = good.clone();
        *marker.last_mut().unwrap() ^= 1;
        not(&marker, "sync marker");
        // (a map block written with its length, its count negative)
        let mut sized_map = b"Obj\x01".to_vec();
        put_long(&mut sized_map, -1);
        put_long(&mut sized_map, 16);
        put_sized(&mut sized_map, b"avro.codec");
        put_sized(&mut sized_map, b"null");
        put_long(&mut sized_map, 0);
        sized_map.extend([9; 16]);
        assert_eq!(avro_plain(&sized_map, 100).unwrap(), avro(&[], &[]));
    }

    proptest! {
        /// Why: what `apache-avro` reads of a rewritten file must be what the file holds,
        /// deflated or stored, and no damage may panic.
        #[test]
        fn an_avro_file_s_blocks_come_back_stored(
            blocks in prop::collection::vec(prop::collection::vec(any::<u8>(), 1..200), 0..5),
            at in any::<prop::sample::Index>(),
            bit in 0u8..8,
        ) {
            let user: (&str, &[u8]) = ("k", b"v");
            let stored: Vec<(i64, &[u8])> = blocks.iter().map(|b| (1, &b[..])).collect();
            let plain = avro(&[user], &stored);
            prop_assert_eq!(&avro_plain(&plain, 0).unwrap(), &plain);
            let packed: Vec<Vec<u8>> = (blocks.iter())
                .map(|b| miniz_oxide::deflate::compress_to_vec(b, 6))
                .collect();
            let packed: Vec<(i64, &[u8])> = packed.iter().map(|b| (1, &b[..])).collect();
            let file = avro(&[user, ("avro.codec", b"deflate")], &packed);
            prop_assert_eq!(&avro_plain(&file, 1000).unwrap(), &plain);
            let _ = avro_plain(&file[..at.index(file.len())], 1000);
            let mut bad = file.clone();
            bad[at.index(file.len())] ^= 1 << bit;
            if let Ok(got) = avro_plain(&bad, 1000) {
                prop_assert!(got.len() <= bad.len() + 1000 + 64);
            }
        }

        /// Why: a header is read from a file others write: whatever its bytes, it is refused
        /// or it ends within them.
        #[test]
        fn a_page_header_of_any_bytes_ends_within_them(
            bytes in prop::collection::vec(any::<u8>(), 0..64),
            values in any::<i32>(),
            sizes in (any::<i32>(), any::<i32>()),
        ) {
            if let Some((_, len)) = page_header(&bytes) {
                prop_assert!(len <= bytes.len());
            }
            let h = page(0, sizes.0.into(), sizes.1.into(), values.into());
            let (got, len) = page_header(&h).unwrap();
            prop_assert_eq!(len, h.len());
            prop_assert_eq!(
                (got.uncompressed, got.compressed, got.values),
                (sizes.0, sizes.1, values)
            );
            for cut in 0..h.len() {
                prop_assert!(page_header(&h[..cut]).is_none());
            }
        }
    }

    /// Why: the other shapes a writer's header takes are read: a v2 data page, statistics, a
    /// sorted dictionary, a checksum; and a field this does not know is refused.
    #[test]
    fn a_page_header_of_each_shape_is_read_and_no_other() {
        // (statistics: two binaries, an i64 and a bool)
        let stats = [0x18, 1, b'a', 0x18, 1, b'b', 0x16, 2, 0x41, 0];
        let mut v1 = vec![0x15, 0, 0x15, 2, 0x15, 2, 0x15, 2, 0x1c, 0x15, 2, 0x15, 0];
        v1.extend([0x15, 6, 0x15, 8, 0x1c]);
        v1.extend(stats);
        v1.extend([0, 0]);
        assert_eq!(page_header(&v1).unwrap().1, v1.len());
        let mut v2 = vec![0x15, 6, 0x15, 2, 0x15, 2, 0x5c];
        v2.extend([
            0x15, 2, 0x15, 0, 0x15, 2, 0x15, 0, 0x15, 0, 0x15, 0, 0x11, 0x1c,
        ]);
        v2.extend(stats);
        v2.extend([0, 0]);
        assert_eq!(page_header(&v2).unwrap().0.kind, DATA_V2);
        let sorted = [
            0x15, 4, 0x15, 2, 0x15, 2, 0x4c, 0x15, 2, 0x15, 0, 0x12, 0, 0,
        ];
        assert_eq!(page_header(&sorted).unwrap().0.kind, DICTIONARY);
        for bad in [
            &[0x05, 2, 0][..],                                 // a long-form field id
            &[0x16, 0, 0],                                     // a type of another width
            &[0x15, 0, 0x15, 2, 0x15, 2, 0],                   // a data page with no header
            &[0x15, 0, 0x15, 2, 0x15, 2, 0x2c, 0x15, 2, 0, 0], // no encoding
            &[0x15, 0, 0x15, 2, 0x15, 2, 0x2c, 0x95, 2, 0, 0], // an unknown field
            &[0x15, 0, 0x15, 2, 0x15, 2, 0x2c, 0x5c, 0x15, 0], // a statistics field of another type
            &[0x15, 0, 0x15, 2, 0x15, 2, 0x2c, 0x5c, 0x18, 9], // a statistic past the end
        ] {
            assert!(page_header(bad).is_none(), "{bad:?}");
        }
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// A page header of any bytes, up to 14: no panic, and one accepted ends within them.
    #[kani::proof]
    #[kani::unwind(16)]
    fn any_page_header_is_refused_or_ends_within_its_bytes() {
        let b: [u8; 14] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= b.len());
        if let Some((_, n)) = page_header(&b[..len]) {
            assert!(n <= len);
        }
    }

    /// An Avro length of any bytes, up to 12: no panic, and what it takes was there.
    #[kani::proof]
    #[kani::unwind(13)]
    fn any_avro_length_takes_no_more_than_is_there() {
        let b: [u8; 12] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= b.len());
        let mut rest = &b[..len];
        if let Some(x) = sized(&mut rest) {
            assert!(x.len() + rest.len() < len);
        }
    }

    /// A dictionary page of any bytes, up to 12: no panic, and its longest string is in it.
    #[kani::proof]
    #[kani::unwind(5)]
    fn any_dictionary_s_longest_string_is_within_it() {
        let b: [u8; 12] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= b.len());
        if let Some(n) = longest(&b[..len], 3) {
            assert!(n <= len as u64);
        }
    }
}
