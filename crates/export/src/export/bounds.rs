//! What a file of the table may make the export allocate. A file comes from a store others can
//! write, so no size it declares is taken before it is held against the file and a bound:
//!
//!   Avro     `avro_plain`: every declared length within the file, deflate blocks inflated to
//!            `INFLATED_BYTES` in all; `apache-avro` then reads stored blocks alone
//!   Parquet  `check_pages`: every page header, before the `parquet` crate reads one: its
//!            sizes, its value counts, its encodings and the file's decoded total
//!            (`decoded_bound`); then each row as it is read (`Budget`)

use anyhow::{Context, Result, bail, ensure};
use apache_avro::Schema;
use parquet::basic::{Compression, Type as Physical};
use parquet::file::metadata::{ColumnChunkMetaData, ParquetMetaData};
use parquet::record::{Field, Row};

use super::Column;

test_pub! {
/// What a whole Avro file's deflated blocks may inflate to (a Parquet page: `PAGE_BOUND`).
pub(super) const INFLATED_BYTES: usize = 2 * crate::archive::MAX_CHUNK as usize;
}
test_pub! {
/// What a Parquet file may decode to, whatever its size: as much as the largest object the
/// export reads (1 GiB)...
pub(super) const FILE_BYTES: u64 = 1 << 30;
}
/// ... and this many bytes a byte of the file, so a large one that was merged before commits
/// and compactions were held to `MERGE_BYTES` keeps its events...
const FILE_RATIO: u64 = 128;
/// ... and no more than this, whatever its size: its rows are held in memory at once.
const FILE_CEILING: u64 = 8 << 30;
/// A name this long or shorter is within a value's charge; a longer one is charged past it.
const NAME_BYTES: usize = 64;
/// The most entries an Avro header's metadata may have (Iceberg's have under ten): each takes
/// 16 times what the shortest takes of the file.
const AVRO_HEADER_ENTRIES: usize = 1024;
/// What one value of a list or a map is charged besides its bytes, and one of a dictionary's.
const VALUE_BYTES: u64 = 32;
/// What a page is charged besides its bytes: empty pages bound too.
const PAGE_BYTES: u64 = 64;
/// What a row is charged besides its values' bytes, and each of its values.
const ROW_BYTES: u64 = 128;
const FIELD_BYTES: u64 = 32;

test_pub! {
/// What a file of `len` bytes may decode to.
pub(super) fn decoded_bound(len: usize) -> u64 {
    let scaled = (len as u64).saturating_mul(FILE_RATIO);
    scaled.clamp(FILE_BYTES, FILE_CEILING)
}
}

test_pub! {
/// What is left of a bound.
#[derive(Debug)]
pub(super) struct Budget {
    pub left: u64,
    bound: u64,
}
}

impl Budget {
    test_pub! {
    pub(super) fn new(bound: u64) -> Self {
        Budget { left: bound, bound }
    }
    }

    fn take(&mut self, n: u64) -> Result<()> {
        self.left = self.left.checked_sub(n).with_context(|| {
            format!(
                "a file of the table that decodes past the {} bytes it may",
                self.bound
            )
        })?;
        Ok(())
    }

    test_pub! {
    /// A row read from a file, charged.
    pub(super) fn row(&mut self, row: &Row) -> Result<()> {
        self.take(ROW_BYTES.saturating_add(row_bytes(row)))
    }
    }
}

/// (a row is built with a copy of each of its fields' names)
fn row_bytes(row: &Row) -> u64 {
    row.get_column_iter()
        .map(|(name, f)| {
            field_bytes(f).saturating_add(name.len().saturating_sub(NAME_BYTES) as u64)
        })
        .fold(0, u64::saturating_add)
}

test_pub! {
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
}

test_pub! {
/// What a file this node writes holds of events at most, a commit's and a compaction's: half
/// what a file may decode to, so it is read back.
pub(super) const MERGE_BYTES: u64 = FILE_BYTES / 2;
}
test_pub! {
/// What one Parquet page may inflate to: as much as a file this node writes holds of events. An
/// event a build's kind decodes may be `MAX_EVENT_BYTES` (256 MiB), past `INFLATED_BYTES`, and
/// is then a file of its own (`split`), its page within this.
pub(super) const PAGE_BOUND: usize = MERGE_BYTES as usize;
}

/// What each value of the column named `name` is charged past its bytes, at least what the
/// reader charges a long name (`row_bytes`, and a list's or a map's path in `check_chunk`).
fn name_bytes(name: &str) -> u64 {
    // (a list's or a map's leaf path is the name and at most 20 bytes more)
    (name.len() + 20).saturating_sub(NAME_BYTES) as u64
}

/// What a row of a file is charged, at least as much as the page walk and `Budget::row` then
/// charge it: a list's or a map's values as the walk charges them.
fn event_bytes(r: &super::Row, columns: &[Column]) -> u64 {
    let text = |s: &str| VALUE_BYTES + s.len() as u64;
    let value = |v: &Option<super::Val>| match v {
        Some(super::Val::Str(s)) => text(s),
        Some(super::Val::List(l)) if !l.is_empty() => l.iter().map(|s| text(s)).sum::<u64>(),
        Some(super::Val::Map(m)) if !m.is_empty() => (m.iter())
            .map(|(k, v)| text(k) + v.as_deref().map_or(VALUE_BYTES, text))
            .sum::<u64>(),
        // (none, or an empty list's or map's one level in each of its columns)
        _ => 2 * VALUE_BYTES,
    };
    [
        ROW_BYTES,
        text(&r.stream),
        text(&r.writer),
        4 * FIELD_BYTES,
        VALUE_BYTES + r.key.len() as u64,
        VALUE_BYTES + r.payload.len() as u64,
        (r.cols.iter().enumerate())
            .map(|(i, v)| {
                let long = columns.get(i).map_or(0, |c| name_bytes(&c.name));
                let values = match v {
                    Some(super::Val::List(l)) => l.len().max(1),
                    Some(super::Val::Map(m)) => 2 * m.len().max(1),
                    _ => 1,
                };
                value(v).saturating_add(long.saturating_mul(1 + values as u64))
            })
            .fold(0, u64::saturating_add),
    ]
    .into_iter()
    .fold(0, u64::saturating_add)
}

test_pub! {
/// What a file's events are charged.
pub(super) fn events_bytes(events: &[super::Row], columns: &[Column]) -> u64 {
    (events.iter().map(|r| event_bytes(r, columns))).fold(0, u64::saturating_add)
}
}

/// `rows`, in order, as the files a commit writes them to: each of `limit` bytes of events at
/// most, or one row.
pub(super) fn split(rows: Vec<super::Row>, columns: &[Column], limit: u64) -> Vec<Vec<super::Row>> {
    split_by(rows, limit, |r| event_bytes(r, columns))
}

/// `items`, in order, in groups of `limit` of what `bytes` charges them at most, or one item.
pub fn split_by<T>(items: Vec<T>, limit: u64, bytes: impl Fn(&T) -> u64) -> Vec<Vec<T>> {
    let mut files: Vec<Vec<T>> = vec![];
    let mut left = 0;
    for r in items {
        let n = bytes(&r);
        match files.last_mut() {
            Some(file) if n <= left => {
                left -= n;
                file.push(r);
            }
            _ => {
                left = limit.saturating_sub(n);
                files.push(vec![r]);
            }
        }
    }
    files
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
test_pub! {
const DICTIONARY: i32 = 2;
}
test_pub! {
const DATA_V2: i32 = 3;
}

test_pub! {
/// A page's header, what the `parquet` crate sizes its work by.
#[derive(Debug, Default, PartialEq, Eq)]
struct PageHeader {
    pub kind: i32,
    pub uncompressed: i32,
    pub compressed: i32,
    pub values: i32,
    encoding: i32,
    /// A data page's definition and repetition levels' encodings.
    pub levels: [i32; 2],
    /// A v2 data page's levels' lengths, uncompressed at its start, and whether what follows
    /// them is stored.
    pub level_bytes: [i32; 2],
    pub stored: bool,
}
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
    fn field(&mut self, last: u8) -> Option<Option<(u8, u8, bool)>> {
        let head = self.byte()?;
        if head == 0 {
            return Some(None);
        }
        let (delta, ty) = (head >> 4, head & 0x0f);
        if delta == 0 || ty == 0 {
            return None;
        }
        // (a bool's two types are its values: 1 true, 2 false)
        let flag = ty == BOOL;
        let ty = if ty == 2 { BOOL } else { ty };
        Some(Some((last.checked_add(delta)?, ty, flag)))
    }

    /// A `Statistics`, passed over: its fields by their types.
    fn statistics(&mut self) -> Option<()> {
        let mut last = 0;
        while let Some((id, ty, _)) = self.field(last)? {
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
        while let Some((id, ty, flag)) = self.field(last)? {
            last = id;
            match (kind, id, ty) {
                (_, 1, I32) => h.values = self.i32()?,
                (DATA | DICTIONARY, 2, I32) | (DATA_V2, 4, I32) => h.encoding = self.i32()?,
                // (the levels' encodings: RLE or BIT_PACKED, which allocate nothing)
                (DATA, 3 | 4, I32) => {
                    let encoding = self.i32()?;
                    matches!(encoding, 3 | 4).then_some(())?;
                    h.levels[usize::from(id == 4)] = encoding;
                }
                (DICTIONARY, 3, BOOL) => {}
                (DATA, 5, STRUCT) | (DATA_V2, 8, STRUCT) => self.statistics()?,
                (DATA_V2, 2 | 3, I32) => {
                    (self.i32()? >= 0).then_some(())?;
                }
                (DATA_V2, 5 | 6, I32) => {
                    h.level_bytes[usize::from(id == 6)] = self.i32().filter(|&n| n >= 0)?;
                }
                (DATA_V2, 7, BOOL) => h.stored = !flag,
                _ => return None,
            }
            seen |= 1u16.checked_shl(u32::from(id))?;
        }
        // (its value count and its encoding)
        let encoding = if kind == DATA_V2 { 4 } else { 2 };
        (seen & (1 << 1 | 1 << encoding) == (1 << 1 | 1 << encoding)).then_some(())
    }
}

test_pub! {
/// The page header `bytes` begin with, and its length: a data page's or a dictionary's, as any
/// writer puts one. Anything else is refused.
fn page_header(bytes: &[u8]) -> Option<(PageHeader, usize)> {
    let mut t = Thrift { bytes, at: 0 };
    let mut h = PageHeader::default();
    let mut last = 0;
    let mut seen = 0u16;
    while let Some((id, ty, _)) = t.field(last)? {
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
}

/// The lengths of the `values` byte strings a dictionary page holds (PLAIN: each a length of
/// 4 bytes, then its bytes).
fn lengths(mut page: &[u8], values: u32) -> Option<Vec<u32>> {
    // (`values` of 4 bytes each are within the page: the caller's)
    let mut lengths = Vec::with_capacity(values as usize);
    for _ in 0..values {
        let (n, rest) = page.split_first_chunk::<4>()?;
        let n = u32::from_le_bytes(*n);
        page = rest.get(n as usize..)?;
        lengths.push(n);
    }
    Some(lengths)
}

/// A level stream of a v1 data page (its length in 4 bytes, then as many), passed over.
fn levels(page: &[u8]) -> Option<&[u8]> {
    let (n, rest) = page.split_first_chunk::<4>()?;
    rest.get(u32::from_le_bytes(*n) as usize..)
}

test_pub! {
/// What a data page's dictionary indices `page` expand to: the lengths (`lengths`) of the
/// first `values` of them. The page is the bit width, then runs (a header's low bit: set, that
/// many groups of 8 packed; clear, one value that many times), as the `parquet` crate reads
/// them.
fn expanded(page: &[u8], lengths: &[u32], values: u32) -> Option<u64> {
    let (&width, mut page) = page.split_first()?;
    let width = usize::from(width);
    (width <= 32).then_some(())?;
    let length = |i: u64| {
        lengths
            .get(usize::try_from(i).ok()?)
            .copied()
            .map(u64::from)
    };
    let mut left = u64::from(values);
    let mut total = 0u64;
    while left > 0 && !page.is_empty() {
        let mut t = Thrift { bytes: page, at: 0 };
        let head = t.varint()?;
        page = &page[t.at..];
        let n = head >> 1;
        (n > 0).then_some(())?;
        if head & 1 == 0 {
            let (value, rest) = page.split_at_checked(width.div_ceil(8))?;
            page = rest;
            let index = (value.iter().rev()).fold(0, |v, &b| v << 8 | u64::from(b));
            let n = n.min(left);
            total = total.saturating_add(length(index)?.saturating_mul(n));
            left -= n;
        } else {
            let bytes = usize::try_from(n).ok()?.checked_mul(width)?;
            let (packed, rest) = page.split_at_checked(bytes)?;
            page = rest;
            let count = n.saturating_mul(8).min(left);
            for k in 0..count {
                let from = k * width as u64;
                let index = (0..width as u64).fold(0, |v, bit| {
                    let at = from + bit;
                    let set = width > 0 && packed[(at / 8) as usize] >> (at % 8) & 1 == 1;
                    v | u64::from(set) << bit
                });
                total = total.saturating_add(length(index)?);
            }
            left -= count;
        }
    }
    Some(total)
}
}

/// The bytes of a page's body as the `parquet` crate reads it: `raw` bytes, stored or inflated.
fn inflated<'a>(
    body: &'a [u8],
    codec: Compression,
    raw: usize,
) -> Result<std::borrow::Cow<'a, [u8]>> {
    Ok(match codec {
        Compression::UNCOMPRESSED => body.into(),
        Compression::ZSTD(_) => crate::proto::zstd_decompress(body, raw)?.into(),
        other => bail!("a page compressed by {other}, which this node does not read"),
    })
}

test_pub! {
/// Every page of every column chunk of `file`, by its header alone (a list's or a map's pages
/// of strings and their dictionary indices also inflated, within its bound), before the `parquet` crate reads one:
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
    let descr = column.column_descr();
    let repeated = descr.max_rep_level() > 0;
    let strings = column.column_type() == Physical::BYTE_ARRAY;
    // (what a value of the dictionary takes at least, in its page)
    let width = match column.column_type() {
        Physical::BYTE_ARRAY | Physical::INT32 | Physical::FLOAT => 4,
        Physical::INT64 | Physical::DOUBLE => 8,
        Physical::INT96 => 12,
        Physical::BOOLEAN | Physical::FIXED_LEN_BYTE_ARRAY => 1,
    };
    // (a list's value is built with its field's name)
    let name = column
        .column_path()
        .string()
        .len()
        .saturating_sub(NAME_BYTES);
    let value = VALUE_BYTES + name as u64;
    // (what a dictionary's value of a fixed length takes)
    let fixed = width.max(u64::try_from(descr.type_length()).unwrap_or(0));
    let mut dictionary: Option<Vec<u32>> = None;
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
            if repeated && strings {
                // (one a chunk: which of two the crate would use is not this walk's to say)
                ensure!(
                    dictionary.is_none(),
                    "a column chunk of two dictionary pages"
                );
                let raw = inflated(body, column.compression(), uncompressed)?;
                dictionary = Some(lengths(&raw, values).context("a damaged dictionary page")?);
            }
        } else if repeated {
            // (a list's values are built into one row, so its pages are charged before a
            // row is: each value, and what the dictionary's indices expand to)
            budget.take(u64::from(values).saturating_mul(value))?;
            let indexed = matches!(h.encoding, 2 | 8);
            if indexed && !strings {
                budget.take(u64::from(values).saturating_mul(fixed))?;
            } else if indexed {
                let dictionary = dictionary
                    .as_deref()
                    .context("a page of indices before its dictionary")?;
                let at = if h.kind == DATA_V2 {
                    let n = h.level_bytes[0] as usize + h.level_bytes[1] as usize;
                    ensure!(n <= body.len() && n <= uncompressed, "a damaged data page");
                    n
                } else {
                    0
                };
                let codec = if h.stored {
                    Compression::UNCOMPRESSED
                } else {
                    column.compression()
                };
                let raw = inflated(&body[at..], codec, uncompressed - at)?;
                let mut indices: &[u8] = &raw;
                if h.kind == DATA {
                    // (its levels first: repetition's, then definition's, each RLE)
                    ensure!(h.levels == [3, 3], "a list's levels that are not RLE");
                    indices = levels(indices)
                        .and_then(levels)
                        .context("a damaged data page")?;
                }
                let n = expanded(indices, dictionary, values)
                    .context("a damaged page of dictionary indices")?;
                budget.take(n)?;
            }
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

test_pub! {
fn put_long(out: &mut Vec<u8>, v: i64) {
    let mut v = ((v << 1) ^ (v >> 63)) as u64;
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}
}

test_pub! {
fn put_sized(out: &mut Vec<u8>, b: &[u8]) {
    put_long(out, b.len() as i64);
    out.extend_from_slice(b);
}
}

test_pub! {
/// An Avro file as `avro_plain` leaves it: its bytes, and each block's value count and place.
#[derive(Debug)]
pub(super) struct Plain {
    pub bytes: Vec<u8>,
    pub(super) blocks: Vec<(u64, std::ops::Range<usize>)>,
}
}

test_pub! {
/// The Avro file `file` with its blocks stored, deflated ones inflated to `cap` bytes in all:
/// what `apache-avro` is handed. It takes a length at its word (it allocates a block, or a
/// header's value, to 512 MiB before it reads it) and inflates each block to as much again, so
/// every length is held here against the file, and every block against the cap. A block holds
/// no more values than bytes.
pub(super) fn avro_plain(file: &[u8], cap: usize) -> Result<Plain> {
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
            ensure!(
                meta.len() < AVRO_HEADER_ENTRIES,
                "an Avro file of more than {AVRO_HEADER_ENTRIES} header entries"
            );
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
    let mut blocks = vec![];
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
        blocks.push((values as u64, out.len() - stored.len()..out.len()));
        out.extend_from_slice(sync);
    }
    Ok(Plain { bytes: out, blocks })
}
}

test_pub! {
/// Holds a block of `values` values of `schema` to its bytes, before `apache-avro` reads it:
/// that crate allocates a `fixed`'s size and a count's items before the bytes are there, and
/// reads a union or a boolean past the end as null. So every value is read here, strictly, and
/// the block holds them and nothing more. (`schema` holds no reference, and no field or item
/// of no bytes: `avro_reader`. The recursion is the schema's depth.)
pub(super) fn avro_block(
    schema: &Schema,
    values: u64,
    budget: &mut Budget,
    mut block: &[u8],
) -> Result<()> {
    for _ in 0..values {
        let read = avro_value(schema, &mut block, budget);
        ensure!(
            budget.left > 0,
            "a file of the table that decodes past the {} bytes it may",
            budget.bound
        );
        read.context("an Avro block cut short, or one whose values are not what its schema says")?;
    }
    ensure!(block.is_empty(), "an Avro block of bytes past its values");
    Ok(())
}
}

/// One value of `s`, passed over and charged what `apache-avro` holds of it: a value, and a
/// record's copy of its fields' names. A budget spent is left at none.
fn avro_value(s: &Schema, b: &mut &[u8], budget: &mut Budget) -> Option<()> {
    let names = match s {
        Schema::Record(r) => r.fields.iter().map(|f| f.name.len() as u64).sum(),
        _ => 0,
    };
    budget.left = budget
        .left
        .saturating_sub(VALUE_BYTES.saturating_add(names));
    (budget.left > 0).then_some(())?;
    let fixed = |b: &mut &[u8], n: usize| -> Option<()> {
        *b = b.get(n..)?;
        Some(())
    };
    match s {
        Schema::Null => Some(()),
        Schema::Boolean => {
            let (&v, rest) = b.split_first()?;
            *b = rest;
            (v <= 1).then_some(())
        }
        Schema::Int
        | Schema::Long
        | Schema::Date
        | Schema::TimeMillis
        | Schema::TimeMicros
        | Schema::TimestampMillis
        | Schema::TimestampMicros
        | Schema::TimestampNanos
        | Schema::LocalTimestampMillis
        | Schema::LocalTimestampMicros
        | Schema::LocalTimestampNanos
        | Schema::Enum(_) => long(b).map(drop),
        Schema::Float => fixed(b, 4),
        Schema::Double => fixed(b, 8),
        Schema::Bytes | Schema::String => sized(b).map(drop),
        Schema::Fixed(f) => fixed(b, f.size),
        Schema::Union(u) => {
            let at = usize::try_from(long(b)?).ok()?;
            avro_value(u.variants().get(at)?, b, budget)
        }
        Schema::Record(r) => (r.fields.iter()).try_for_each(|f| avro_value(&f.schema, b, budget)),
        Schema::Array(a) => avro_items(b, |b| avro_value(&a.items, b, budget)),
        Schema::Map(m) => avro_items(b, |b| {
            sized(b)?;
            avro_value(&m.types, b, budget)
        }),
        // (the other logical types: none in a manifest)
        _ => None,
    }
}

/// An array's or a map's blocks of items, each item `item`, to the block of none.
fn avro_items(b: &mut &[u8], mut item: impl FnMut(&mut &[u8]) -> Option<()>) -> Option<()> {
    loop {
        let mut n = long(b)?;
        if n == 0 {
            return Some(());
        }
        // (a negative count is followed by the block's length in bytes)
        if n < 0 {
            long(b)?;
            n = n.checked_neg()?;
        }
        for _ in 0..n {
            let before = b.len();
            item(b)?;
            (b.len() < before).then_some(())?;
        }
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// What a page header's walk reads it with, on any bytes, up to 12: a field, a number and
    /// a size end within them (the walk over them is the props': it did not finish here).
    #[kani::proof]
    #[kani::unwind(13)]
    fn any_thrift_field_and_number_end_within_their_bytes() {
        let b: [u8; 12] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= b.len());
        let mut t = Thrift {
            bytes: &b[..len],
            at: 0,
        };
        let _ = t.field(kani::any());
        let _ = t.i32();
        assert!(t.at <= len);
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

    /// Dictionary indices of 3 bytes, of widths up to 2 bits (wider ones ran Kani out of
    /// memory): no panic, and no more counted than the page says it holds, each the longest
    /// string at most.
    #[kani::proof]
    #[kani::unwind(6)]
    fn any_dictionary_indices_count_no_more_than_their_values() {
        let b: [u8; 3] = kani::any();
        kani::assume(b[0] <= 2);
        let values: u32 = kani::any();
        kani::assume(values <= 4);
        if let Some(n) = expanded(&b, &[3, 5], values) {
            assert!(n <= 5 * u64::from(values));
        }
    }
}
