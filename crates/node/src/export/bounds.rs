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

/// What a whole Avro file's deflated blocks may inflate to (a Parquet page: `PAGE_BOUND`).
pub(super) const INFLATED_BYTES: usize = 2 * crate::archive::MAX_CHUNK as usize;
/// What a Parquet file may decode to, whatever its size: as much as the largest object the
/// export reads (1 GiB)...
pub(super) const FILE_BYTES: u64 = 1 << 30;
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

/// What a file of `len` bytes may decode to.
pub(super) fn decoded_bound(len: usize) -> u64 {
    let scaled = (len as u64).saturating_mul(FILE_RATIO);
    scaled.clamp(FILE_BYTES, FILE_CEILING)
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
                "a file of the table that decodes past the {} bytes it may",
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

/// (a row is built with a copy of each of its fields' names)
fn row_bytes(row: &Row) -> u64 {
    row.get_column_iter()
        .map(|(name, f)| {
            field_bytes(f).saturating_add(name.len().saturating_sub(NAME_BYTES) as u64)
        })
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

/// What a file this node writes holds of events at most, a commit's and a compaction's: half
/// what a file may decode to, so it is read back.
pub(super) const MERGE_BYTES: u64 = FILE_BYTES / 2;
/// What one Parquet page may inflate to: as much as a file this node writes holds of events. An
/// event a build's kind decodes may be `MAX_EVENT_BYTES` (256 MiB), past `INFLATED_BYTES`, and
/// is then a file of its own (`split`), its page within this.
pub(super) const PAGE_BOUND: usize = MERGE_BYTES as usize;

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

/// What a file's events are charged.
pub(super) fn events_bytes(events: &[super::Row], columns: &[Column]) -> u64 {
    (events.iter().map(|r| event_bytes(r, columns))).fold(0, u64::saturating_add)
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
    /// A data page's definition and repetition levels' encodings.
    levels: [i32; 2],
    /// A v2 data page's levels' lengths, uncompressed at its start, and whether what follows
    /// them is stored.
    level_bytes: [i32; 2],
    stored: bool,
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

/// An Avro file as `avro_plain` leaves it: its bytes, and each block's value count and place.
#[derive(Debug)]
pub(super) struct Plain {
    pub(super) bytes: Vec<u8>,
    pub(super) blocks: Vec<(u64, std::ops::Range<usize>)>,
}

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

#[cfg(test)]
mod props {
    use super::super::iceberg::{ManifestFileAvro, read_manifest_list_bytes};
    use super::super::{
        Column, Kind, Limits, Row, Source, Val, live_files, live_files_iceberg,
        parquet_rows_within, rows_of, scan, scan_iceberg, un_uri, write_rows,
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
        /// 3 INT96, 6 byte arrays.
        physical: i64,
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
                physical: 6,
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
        int(&mut f, 1, 5, c.physical);
        int(&mut f, 2, 5, c.repetition);
        f.extend([0x18, 1, b'c', 0]);
        int(&mut f, 1, 6, rows);
        f.extend([0x19, 0x1c]); // one row group
        f.extend([0x19, 0x1c]); // one column chunk
        int(&mut f, 2, 6, 4);
        f.push(0x1c); // its metadata
        int(&mut f, 1, 5, c.physical);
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
        // (a size in a varint that never ends)
        refused(
            one([&[0x15, 0x00, 0x15][..], &[0x80; 11]].concat()),
            "page header",
        );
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
        // (an INT96 takes 12 bytes: 5 hold none)
        let int96 = Chunk {
            physical: 3,
            ..Default::default()
        };
        refused(dictionary(1, int96), "says it holds 1 values");
        let repeated = Chunk {
            repetition: 2,
            ..Default::default()
        };
        assert!(check(&dictionary(1, repeated)).is_ok());
        // (a list's plain page: charged its values)
        let plain = chunked(&with(page(0, 5, n, 1), &body), 1, false, repeated);
        assert!(check(&plain).is_ok());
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
        check_pages(file, r.metadata(), PAGE_BOUND, &mut budget)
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
        assert_eq!(decoded_bound(16 << 20), 2 << 30);
        assert_eq!(decoded_bound(1 << 30), 8 << 30);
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

    /// Why: the compactor beside the nodes has its node behind an `Arc`: what it is told of the
    /// node's logs, batches, holes and times is what the node itself says.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_shared_node_says_what_the_node_says() {
        use super::super::Host;
        let (node, _data, _table, _url) = node("delta", 2).await;
        append(&node, 0).await;
        append(&node, 1).await;
        let (one, both) = (&*node, &node);
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        assert_eq!(Host::compacts(both, "s"), Host::compacts(one, "s"));
        let of = |f: Vec<crate::proto::Frontier>| f.into_iter().map(|f| f.log).collect::<Vec<_>>();
        let logs = of(Host::logs_of(both, "s").unwrap());
        assert_eq!(logs, of(Host::logs_of(one, "s").unwrap()));
        assert_eq!(logs, std::slice::from_ref(&log));
        let got = Host::batches(both, &log, 0, 1 << 20).unwrap();
        assert_eq!(got.len(), 2);
        assert_eq!(got, Host::batches(one, &log, 0, 1 << 20).unwrap());
        assert_eq!(
            Host::past_gone(both, &log, 0),
            Host::past_gone(one, &log, 0)
        );
        let at = Host::cursor_at(both, "s", 0).unwrap();
        assert_eq!(at, Host::cursor_at(one, "s", 0).unwrap());
    }

    /// Why: an error says which file, or an operator of a table of thousands finds it by hand.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refused_file_is_named() {
        let (node, _data, table, url) = node("delta", 2).await;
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
            let (node, _data, _table, url) = node(format, 3).await;
            let x = node.exporter.as_ref().unwrap();
            let live = async || match format {
                "delta" => live_files(&url).await.unwrap().len(),
                _ => live_files_iceberg(&url).await.unwrap().len(),
            };
            let one = events_bytes(&[row(b"x".to_vec(), vec![])], &[]);
            x.merge_bytes.store(2 * one + 100, Relaxed);
            for seq in 0..3 {
                append(&node, seq).await;
            }
            assert_eq!(live().await, 2, "{format}: two of three merged");
            assert_eq!(rows(format, &url).await, 3, "{format}");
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
        assert!(events_bytes(&rows, &columns()) >= (1 << 20) - read.left);
    }

    /// A node of one exported stream, its table of `format`, compacting two files.
    async fn node(
        format: &str,
        compact_files: usize,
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
            "compact_files": compact_files,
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
        append_of(node, seq, b"x").await;
    }

    async fn append_of(node: &std::sync::Arc<LocalNode>, seq: u64, payload: &[u8]) {
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        let b = Batch::encode(&log, seq, &[(seq + 1, payload)]).unwrap();
        assert!(node.append(1, b).await.is_success());
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
    }

    // ---- Avro ----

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
        assert_eq!(
            avro_plain(&good, 100).unwrap().bytes,
            avro(&[], &[(1, &[1; 60])])
        );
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
        assert_eq!(avro_plain(&sized_map, 100).unwrap().bytes, avro(&[], &[]));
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
            prop_assert_eq!(&avro_plain(&plain, 0).unwrap().bytes, &plain);
            let packed: Vec<Vec<u8>> = (blocks.iter())
                .map(|b| miniz_oxide::deflate::compress_to_vec(b, 6))
                .collect();
            let packed: Vec<(i64, &[u8])> = packed.iter().map(|b| (1, &b[..])).collect();
            let file = avro(&[user, ("avro.codec", b"deflate")], &packed);
            prop_assert_eq!(&avro_plain(&file, 1000).unwrap().bytes, &plain);
            let _ = avro_plain(&file[..at.index(file.len())], 1000);
            let mut bad = file.clone();
            bad[at.index(file.len())] ^= 1 << bit;
            if let Ok(got) = avro_plain(&bad, 1000) {
                prop_assert!(got.bytes.len() <= bad.len() + 1000 + 64);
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

    /// Why (independent review): a list's or a map's dictionary-encoded values were each
    /// charged the dictionary's longest, so one long value made the node refuse its own file.
    #[test]
    fn a_map_with_one_long_value_reads_back() {
        let rows: Vec<Row> = (0..10_000)
            .map(|i| {
                let mut m: Vec<(String, Option<String>)> = (0..12)
                    .map(|k| (format!("k{k}"), Some("v".into())))
                    .collect();
                if i == 0 {
                    m[0].1 = Some("x".repeat(10_240));
                }
                row(vec![], vec![None, Some(Val::Map(m)), None, None])
            })
            .collect();
        let file = write_rows(&rows, &columns(), 1).unwrap();
        assert_eq!(rows_of(file.into()).unwrap().len(), 10_000);
    }

    /// Why (independent review): what a compaction counts must cover what the page walk
    /// charges too, or a list of short strings merges into a file the walk refuses.
    #[test]
    fn a_merge_counts_what_the_page_walk_charges() {
        let list = Some(Val::List(vec![String::new(); 100_000]));
        let rows = vec![row(vec![], vec![list, None, None, None]); 3];
        let file = write_rows(&rows, &columns(), 1).unwrap();
        let file = Bytes::from(file);
        let r = SerializedFileReader::new(file.clone()).unwrap();
        let mut budget = Budget::new(2 * events_bytes(&rows, &columns()));
        check_pages(&file, r.metadata(), PAGE_BOUND, &mut budget).unwrap();
    }

    /// Why (independent review): a row is built with its fields' names, once a value in a
    /// list, so a long name is memory the file's values multiply.
    #[test]
    fn a_long_name_in_a_list_is_charged_each_value() {
        let cols = vec![Column {
            name: "n".repeat(100_000),
            from: Source::Json("/n".into()),
            kind: Kind::List,
        }];
        let list = Some(Val::List(vec![String::new(); 1000]));
        let file = write_rows(&[row(vec![], vec![list])], &cols, 1).unwrap();
        let err = within(&file, 1 << 20, 20 << 20).unwrap_err();
        assert!(format!("{err:#}").contains("decodes past"), "{err:#}");
    }

    /// Why (independent review): a commit had no bound, so `target_file_bytes` of gigabytes
    /// wrote a file the node then refused.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_commit_writes_no_file_past_what_one_may_hold() {
        for format in ["delta", "iceberg"] {
            let (node, _data, _table, url) = node(format, 100).await;
            let x = node.exporter.as_ref().unwrap();
            x.merge_bytes.store(1000, Relaxed);
            let log = LogId {
                stream: "s".into(),
                writer: "w".into(),
                epoch: 1,
            };
            let events: Vec<(u64, &[u8])> = (1..=10).map(|i| (i, &b"x"[..])).collect();
            let b = Batch::encode(&log, 0, &events).unwrap();
            assert!(node.append(1, b).await.is_success());
            node.export_pass_at(crate::store::now_ms()).await.unwrap();
            let files = match format {
                "delta" => live_files(&url).await.unwrap().len(),
                _ => live_files_iceberg(&url).await.unwrap().len(),
            };
            assert!(files > 1, "{format}: {files}");
            assert_eq!(rows(format, &url).await, 10, "{format}");
        }
    }

    async fn rows(format: &str, url: &str) -> usize {
        match format {
            "delta" => scan(url).await.unwrap().len(),
            _ => scan_iceberg(url).await.unwrap().len(),
        }
    }

    /// Why (independent review): a file a compaction could not read failed every pass after
    /// it, so nothing more was exported.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_file_a_compaction_cannot_read_is_set_aside() {
        // (of two files, one unreadable: nothing to merge it with)
        for (format, compact) in [("delta", 3), ("iceberg", 3), ("delta", 2), ("iceberg", 2)] {
            let (node, _data, table, url) = node(format, compact).await;
            append(&node, 0).await;
            let first = match format {
                "delta" => un_uri(&live_files(&url).await.unwrap()[0]).unwrap(),
                _ => live_files_iceberg(&url).await.unwrap()[0].clone(),
            };
            std::fs::write(table.path().join(first), b"junk").unwrap();
            for seq in 1..5 {
                append(&node, seq).await;
            }
            let files = match format {
                "delta" => live_files(&url).await.unwrap().len(),
                _ => live_files_iceberg(&url).await.unwrap().len(),
            };
            assert!(files < 5, "{format}: the others merge: {files}");
        }
    }

    /// Why (independent review): files too big to merge, smallest by their compressed size,
    /// were picked first at every pass, and nothing in their partition was ever merged.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn files_too_big_to_merge_leave_the_others_to() {
        for format in ["delta", "iceberg"] {
            let (node, _data, _table, url) = node(format, 4).await;
            let x = node.exporter.as_ref().unwrap();
            x.merge_bytes.store(50_000, Relaxed);
            let noise: Vec<u8> = (0..3000u32).map(|_| rand::random()).collect();
            let zeros = vec![0; 40_000];
            for (seq, payload) in [&zeros, &zeros, &noise, &noise].into_iter().enumerate() {
                append_of(&node, seq as u64, payload).await;
            }
            for _ in 0..3 {
                node.export_pass_at(crate::store::now_ms()).await.unwrap();
            }
            let files = match format {
                "delta" => live_files(&url).await.unwrap().len(),
                _ => live_files_iceberg(&url).await.unwrap().len(),
            };
            assert_eq!(files, 3, "{format}: the two small ones merged");
        }
    }

    /// Why (independent review): a header of empty entries took 16 times its bytes.
    #[test]
    fn an_avro_header_of_many_entries_is_refused() {
        let meta: Vec<(&str, &[u8])> = vec![("", b""); 2000];
        not(&avro(&meta, &[]), "header entries");
    }

    /// A manifest list of `schema` and one block of `values` values, `block`.
    fn listed(schema: &str, values: i64, block: &[u8]) -> Vec<u8> {
        avro(&[("avro.schema", schema.as_bytes())], &[(values, block)])
    }

    /// Why (independent review): `apache-avro` allocates a `fixed`'s size before it reads
    /// it (an abort), reads a union or a boolean past a block's end as null (values no byte
    /// is for), and builds a value for a field no byte encodes.
    #[test]
    fn an_avro_block_is_read_only_as_its_schema_and_bytes_say() {
        let refused = |file: Vec<u8>, why: &str| {
            let err = read_manifest_list_bytes(&file).unwrap_err();
            assert!(format!("{err:#}").contains(why), "{why}: {err:#}");
        };
        let record = |field: &str| {
            format!(r#"{{"type":"record","name":"o","fields":[{{"name":"a","type":{field}}}]}}"#)
        };
        let huge = record(r#"{"type":"fixed","name":"f","size":4611686018427387904}"#);
        refused(listed(&huge, 1, b"x"), "cut short");
        let unions = record(r#"{"type":"array","items":["null","long"]}"#);
        let mut claim = vec![];
        put_long(&mut claim, 1000);
        refused(listed(&unions, 1, &claim), "cut short");
        let nulls = r#"{"type":"record","name":"o","fields":
            [{"name":"a","type":"long"},{"name":"b","type":"null"}]}"#;
        refused(listed(nulls, 1, b"x"), "no bytes encode");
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

    /// Why: a v2 page keeps its levels ahead of its body and may store it as it is, so a
    /// list's indices are counted from past them, and the levels may not pass the page.
    #[test]
    fn a_v2_page_of_a_list_s_indices_is_counted_past_its_levels() {
        let dictionary = with(page(2, 5, 5, 1), b"\x01\0\0\0x");
        // (the indices: a width of one bit, one value of entry 0; two level bytes before)
        let body = [9u8, 9, 1, 2, 0];
        let v2 = |levels: i64, stored: bool| {
            let mut f = vec![];
            int(&mut f, 1, 5, 3);
            int(&mut f, 1, 5, body.len() as i64);
            int(&mut f, 1, 5, body.len() as i64);
            f.push(0x5c); // field 8, a struct
            int(&mut f, 1, 5, 1); // values
            int(&mut f, 1, 5, 0); // nulls
            int(&mut f, 1, 5, 1); // rows
            int(&mut f, 1, 5, 8); // RLE_DICTIONARY
            int(&mut f, 1, 5, levels - 1);
            int(&mut f, 1, 5, 1);
            f.push(if stored { 0x12 } else { 0x11 }); // is_compressed
            f.extend([0, 0]);
            let pages = [dictionary.clone(), with(f, &body)].concat();
            let c = Chunk {
                repetition: 2,
                codec: 0,
                ..Default::default()
            };
            check(&chunked(&pages, 1, true, c))
        };
        for stored in [true, false] {
            v2(2, stored).unwrap();
            let err = v2(6, stored).unwrap_err();
            assert!(format!("{err:#}").contains("damaged data page"), "{err:#}");
        }
    }

    /// Why: a block is passed over by its schema, whatever shapes a writer's holds (floats,
    /// maps, a null branch, a count with its block's length); a logical type no manifest
    /// has is refused, not guessed at.
    #[test]
    fn an_avro_value_of_each_shape_is_passed_over() {
        let schema = Schema::parse_str(
            r#"{"type":"record","name":"o","fields":[
                {"name":"f","type":"float"},{"name":"d","type":"double"},
                {"name":"m","type":{"type":"map","values":"long"}},
                {"name":"u","type":["null","long"]},
                {"name":"a","type":{"type":"array","items":"long"}}]}"#,
        )
        .unwrap();
        let mut b = vec![0; 12];
        put_long(&mut b, 1);
        put_sized(&mut b, b"k");
        put_long(&mut b, 7);
        put_long(&mut b, 0);
        put_long(&mut b, 0); // the union's null
        put_long(&mut b, -2); // two items, their length in bytes next
        put_long(&mut b, 2);
        put_long(&mut b, 1);
        put_long(&mut b, 2);
        put_long(&mut b, 0);
        avro_block(&schema, 1, &mut Budget::new(FILE_BYTES), &b).unwrap();
        for cut in 0..b.len() {
            assert!(
                avro_block(&schema, 1, &mut Budget::new(FILE_BYTES), &b[..cut]).is_err(),
                "{cut}"
            );
        }
        let uuid = Schema::parse_str(r#"{"type":"string","logicalType":"uuid"}"#).unwrap();
        assert!(avro_block(&uuid, 1, &mut Budget::new(FILE_BYTES), b"\x02x").is_err());
    }

    /// Why: what a compaction counts and what the walk charges are what keeps a file readable:
    /// each term, to the byte.
    #[test]
    fn what_events_and_pages_are_charged_is_exact() {
        assert_eq!(INFLATED_BYTES, 128 << 20);
        assert_eq!(MERGE_BYTES, 1 << 29);
        let cols = vec![
            Some(Val::Str("abc".into())),
            None,
            Some(Val::List(vec![])),
            Some(Val::List(vec!["ab".into(), "".into()])),
            Some(Val::Map(vec![])),
            Some(Val::Map(vec![
                ("k".into(), Some("v".into())),
                ("n".into(), None),
            ])),
        ];
        let r = row(b"payload".to_vec(), cols);
        let text = |n: usize| 32 + n as u64;
        let fixed = 128 + text(r.stream.len()) + text(r.writer.len()) + 4 * 32;
        let body = text(r.key.len()) + text(7);
        let values = text(3) + 64 + 64 + 66 + 64 + 131;
        assert_eq!(events_bytes(&[r], &[]), fixed + body + values);

        // (a list's chunk: its dictionary of one value, then a plain page of one)
        let body = zstd_frame(b"\x01\0\0\0x");
        let n = body.len() as i64;
        let pages = [with(page(2, 5, n, 1), &body), with(page(0, 5, n, 1), &body)].concat();
        let c = Chunk {
            repetition: 2,
            ..Default::default()
        };
        let file = chunked(&pages, 1, true, c);
        let r = SerializedFileReader::new(file.clone()).unwrap();
        let mut budget = Budget::new(1000);
        check_pages(&file, r.metadata(), 1 << 20, &mut budget).unwrap();
        assert_eq!(1000 - budget.left, (64 + 5 + 32) + (64 + 5 + 32));
        // (a dictionary of numbers is no string's: its lengths are not read)
        let numbers = zstd_frame(&[9, 0, 0, 0, 9, 0, 0, 0]);
        let int32 = Chunk { physical: 1, ..c };
        let pages = with(page(2, 8, numbers.len() as i64, 2), &numbers);
        check(&chunked(&pages, 1, true, int32)).unwrap();
    }

    /// Why: a page's values may inflate to what its levels leave of its declared size, no more.
    #[test]
    fn a_v2_page_s_values_inflate_to_no_more_than_its_levels_leave() {
        let values = zstd_frame(&[1, 2, 0]);
        let body = [&[9u8, 9][..], &values].concat();
        for (uncompressed, ok) in [(5, true), (4, false)] {
            let mut f = vec![];
            int(&mut f, 1, 5, 3);
            int(&mut f, 1, 5, uncompressed);
            int(&mut f, 1, 5, body.len() as i64);
            f.push(0x5c);
            for v in [1, 0, 1, 8, 1, 1] {
                int(&mut f, 1, 5, v);
            }
            f.extend([0, 0]);
            let dictionary = zstd_frame(b"\x01\0\0\0x");
            let pages = [
                with(page(2, 5, dictionary.len() as i64, 1), &dictionary),
                with(f, &body),
            ]
            .concat();
            let c = Chunk {
                repetition: 2,
                ..Default::default()
            };
            assert_eq!(check(&chunked(&pages, 1, true, c)).is_ok(), ok);
        }
    }

    /// Why: a row's charge is its values' bytes, however they nest.
    #[test]
    fn each_kind_of_value_read_is_charged_its_bytes() {
        let list = Some(Val::List(vec!["ab".into(), "".into()]));
        let map = Some(Val::Map(vec![
            ("k".into(), Some("vv".into())),
            ("n".into(), None),
        ]));
        let text = Some(Val::Str("abc".into()));
        let rows = vec![row(vec![], vec![list, map, text, None])];
        let file = Bytes::from(write_rows(&rows, &columns(), 1).unwrap());
        let r = SerializedFileReader::new(file).unwrap();
        let read = r.get_row_iter(None).unwrap().next().unwrap().unwrap();
        let cols = columns();
        let of = |name: &str| {
            let (_, f) = read.get_column_iter().find(|(n, _)| *n == name).unwrap();
            field_bytes(f)
        };
        assert_eq!(of(&cols[0].name), 32 + (32 + 2) + 32);
        assert_eq!(of(&cols[1].name), 32 + (33 + 34) + (33 + 32));
        assert_eq!(of(&cols[2].name), 32 + 3);

        // (a struct: none this node writes, one another writer may)
        use parquet::data_type::{ByteArray, ByteArrayType};
        let schema = parquet::schema::parser::parse_message_type(
            "message m { required group g { required binary s (UTF8); } }",
        )
        .unwrap();
        let mut file = vec![];
        let mut w = parquet::file::writer::SerializedFileWriter::new(
            &mut file,
            std::sync::Arc::new(schema),
            Default::default(),
        )
        .unwrap();
        let mut group = w.next_row_group().unwrap();
        let mut column = group.next_column().unwrap().unwrap();
        column
            .typed::<ByteArrayType>()
            .write_batch(&[ByteArray::from("abcd")], None, None)
            .unwrap();
        column.close().unwrap();
        group.close().unwrap();
        w.close().unwrap();
        let r = SerializedFileReader::new(Bytes::from(file)).unwrap();
        let read = r.get_row_iter(None).unwrap().next().unwrap().unwrap();
        let (_, f) = read.get_column_iter().next().unwrap();
        assert_eq!(field_bytes(f), 32 + (32 + 4));
    }

    /// Why: what the walk reads of a header is what it checks: each field in its place, none
    /// left out, given twice or of another page's kind.
    #[test]
    fn a_page_header_s_fields_are_read_into_their_places() {
        // (a v1 data page's level encodings: two, not one twice)
        let v1 = [
            0x15, 0, 0x15, 2, 0x15, 2, 0x2c, 0x15, 2, 0x15, 0, 0x15, 6, 0x15, 8, 0, 0,
        ];
        assert_eq!(page_header(&v1).unwrap().0.levels, [3, 4]);
        for (is_compressed, stored) in [(0x11, false), (0x12, true)] {
            let v2 = [
                0x15,
                6,
                0x15,
                2,
                0x15,
                2,
                0x5c,
                0x15,
                2,
                0x35,
                0,
                0x15,
                2,
                0x15,
                4,
                is_compressed,
                0,
                0,
            ];
            let h = page_header(&v2).unwrap().0;
            assert_eq!((h.level_bytes, h.stored), ([1, 2], stored));
        }
        for bad in [
            // (a field's id in the long form: a field given twice)
            &[
                0x15, 0, 0x15, 2, 0x15, 2, 0x05, 2, 0x2c, 0x15, 2, 0x15, 0, 0, 0,
            ][..],
            // (a data page with a dictionary's header too, or a v2 page's)
            &[
                0x15, 0, 0x15, 2, 0x15, 2, 0x2c, 0x15, 2, 0x15, 0, 0, 0x2c, 0x15, 2, 0x15, 0, 0, 0,
            ],
            &[
                0x15, 0, 0x15, 2, 0x15, 2, 0x2c, 0x15, 2, 0x15, 0, 0, 0x3c, 0x15, 2, 0x35, 0, 0, 0,
            ],
            // (a dictionary page with a data page's header too)
            &[
                0x15, 4, 0x15, 2, 0x15, 2, 0x2c, 0x15, 2, 0x15, 0, 0, 0x2c, 0x15, 2, 0x15, 0, 0, 0,
            ],
            // (no kind, no uncompressed size, no compressed size)
            &[0x25, 2, 0x15, 2, 0x2c, 0x15, 2, 0x15, 0, 0, 0],
            &[0x15, 0, 0x25, 2, 0x2c, 0x15, 2, 0x15, 0, 0, 0],
            &[0x15, 0, 0x15, 2, 0x3c, 0x15, 2, 0x15, 0, 0, 0],
        ] {
            assert!(page_header(bad).is_none(), "{bad:?}");
        }
    }

    /// Why: the indices' expansion is charged, so each run counts, at any width.
    #[test]
    fn dictionary_indices_expand_to_their_entries_lengths() {
        for (page, lengths, values, total) in [
            (&[1u8, 2, 0, 0][..], &[3u32][..], 1, Some(3)), // bytes past the last value
            (&[1, 0, 0, 2, 0], &[3], 1, None),              // a run of none
            (&[16, 2, 0, 1], &[3], 1, None),                // an index past the dictionary
            (&[1, 4, 0, 4, 1], &[3, 5], 4, Some(16)),       // two repeated runs
            (&[1, 3, 0xff, 3, 0], &[3, 5], 16, Some(64)),   // two packed runs
            (&[1, 3, 0xaa], &[3, 5], 8, Some(32)),
            (&[2, 3, 0xe4, 0x1b], &[1, 10, 100, 1000], 8, Some(2222)),
            (&[1, 3, 0xff, 3, 0], &[3, 5], 8, Some(40)), // a run past the last value
        ] {
            assert_eq!(expanded(page, lengths, values), total, "{page:?}");
        }
    }

    /// Why: a count with its block's length, a fixed and an item of no bytes, each as the
    /// format has them.
    #[test]
    fn avro_items_are_counted_apart_from_their_bytes() {
        let strings = Schema::parse_str(r#"{"type":"array","items":"string"}"#).unwrap();
        // (-2 items, of 4 bytes)
        avro_block(
            &strings,
            1,
            &mut Budget::new(FILE_BYTES),
            &[3, 8, 2, b'a', 2, b'b', 0],
        )
        .unwrap();
        let fixed = Schema::parse_str(r#"{"type":"fixed","name":"f","size":3}"#).unwrap();
        avro_block(&fixed, 1, &mut Budget::new(FILE_BYTES), b"abc").unwrap();
        let nulls = Schema::parse_str(r#"{"type":"array","items":"null"}"#).unwrap();
        assert!(avro_block(&nulls, 1, &mut Budget::new(FILE_BYTES), &[4, 0]).is_err());
    }

    /// Why: files merge up to exactly what a compaction takes, and any number of them.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_compaction_merges_up_to_its_bound_exactly() {
        for format in ["delta", "iceberg"] {
            let (node, _data, table, url) = node(format, 3).await;
            let x = node.exporter.as_ref().unwrap();
            append(&node, 0).await;
            let first = match format {
                "delta" => un_uri(&live_files(&url).await.unwrap()[0]).unwrap(),
                _ => live_files_iceberg(&url).await.unwrap()[0].clone(),
            };
            let bytes = std::fs::read(table.path().join(first)).unwrap();
            let one = events_bytes(&rows_of(bytes.into()).unwrap(), &[]);
            // (three files of one event each: the bound holds exactly all three)
            x.merge_bytes.store(3 * one, Relaxed);
            append(&node, 1).await;
            append(&node, 2).await;
            let files = match format {
                "delta" => live_files(&url).await.unwrap().len(),
                _ => live_files_iceberg(&url).await.unwrap().len(),
            };
            assert_eq!(files, 1, "{format}");
            assert_eq!(rows(format, &url).await, 3, "{format}");
        }
    }

    /// Why (independent review): an exported event may decode past a batch's bound
    /// (`MAX_EVENT_BYTES`), and its file must still read back.
    #[test]
    fn a_value_past_128_mib_reads_back() {
        let rows = vec![row(vec![7; 150 << 20], vec![])];
        let file = write_rows(&rows, &[], 1).unwrap();
        assert_eq!(rows_of(file.into()).unwrap(), rows);
    }

    /// Why (independent review): `apache-avro` copies a record's field names into every value
    /// of it, so a long name is memory a block's values multiply.
    #[test]
    fn a_long_avro_field_name_is_charged_each_record() {
        let schema = Schema::parse_str(&format!(
            r#"{{"type":"array","items":{{"type":"record","name":"o","fields":
                [{{"name":"{}","type":"boolean"}}]}}}}"#,
            "n".repeat(1 << 20),
        ))
        .unwrap();
        let mut b = vec![];
        put_long(&mut b, 20_000);
        b.extend([0; 20_000]);
        put_long(&mut b, 0);
        let err = avro_block(&schema, 1, &mut Budget::new(FILE_BYTES), &b).unwrap_err();
        assert!(format!("{err:#}").contains("decodes past"), "{err:#}");
    }

    /// Why (independent review): a null value is held as a value, so a file of many null
    /// columns takes memory its bytes do not show.
    #[test]
    fn a_null_value_is_charged_what_it_takes_in_memory() {
        let cols: Vec<Column> = (0..100)
            .map(|i| Column {
                name: format!("c{i}"),
                from: Source::Json(format!("/{i}")),
                kind: Kind::Long,
            })
            .collect();
        let rows = vec![row(vec![], vec![None; 100])];
        let file = Bytes::from(write_rows(&rows, &cols, 1).unwrap());
        let r = SerializedFileReader::new(file).unwrap();
        let read = r.get_row_iter(None).unwrap().next().unwrap().unwrap();
        let mut budget = Budget::new(1 << 20);
        budget.row(&read).unwrap();
        let taken = (1 << 20) - budget.left;
        let held = 100 * std::mem::size_of::<Option<Val>>() as u64;
        assert!(taken >= held, "{taken} < {held}");
    }

    /// Why (independent review): the reader charges a long column name to each value of a map
    /// of it, so what a commit counts must too, or the node writes a file it refuses.
    #[test]
    fn a_commit_counts_a_long_name_as_reading_does() {
        let cols = vec![Column {
            name: "n".repeat(200),
            from: Source::Json("/n".into()),
            kind: Kind::Map,
        }];
        let entries = (0..1000)
            .map(|i| (i.to_string(), Some("v".into())))
            .collect();
        let rows = vec![row(vec![], vec![Some(Val::Map(entries))])];
        let file = Bytes::from(write_rows(&rows, &cols, 1).unwrap());
        let r = SerializedFileReader::new(file.clone()).unwrap();
        // (a file holds half what it may decode to: `MERGE_BYTES`)
        let mut budget = Budget::new(2 * events_bytes(&rows, &cols));
        check_pages(&file, r.metadata(), PAGE_BOUND, &mut budget).unwrap();
        for read in r.get_row_iter(None).unwrap() {
            budget.row(&read.unwrap()).unwrap();
        }
    }

    /// Why (independent review): a row of very many small values can be charged more than any
    /// file may decode to, and its file could then not be read: it is left out, counted.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_row_no_file_may_hold_is_left_out_and_counted() {
        for format in ["delta", "iceberg"] {
            let (node, _data, _table, url) = node(format, 100).await;
            let x = node.exporter.as_ref().unwrap();
            x.row_bytes.store(2000, Relaxed);
            append_of(&node, 0, &[b'x'; 4000]).await;
            append(&node, 1).await;
            assert_eq!(rows(format, &url).await, 1, "{format}");
            assert_eq!(x.stats.skipped.load(Relaxed), 1, "{format}");
        }
    }

    /// Why (independent review): a row left out opens no partition, so it takes no other
    /// partition's place under `max_open_partitions`.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_row_left_out_takes_no_partition_s_place() {
        let (data, table) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let url = format!("file://{}", table.path().display());
        let mut c = NodeConfig::single(0, "a", data.path().into(), "tok".into());
        let x = serde_json::json!({
            "url": url, "max_delay_ms": 0, "interval_ms": 60_000, "max_open_partitions": 1,
        });
        c.export = Some(serde_json::from_value(x).unwrap());
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        c.streams.insert("s".into(), class);
        let node = LocalNode::open(c).await.unwrap();
        let x = node.exporter.as_ref().unwrap();
        x.row_bytes.store(2000, Relaxed);
        let log = LogId {
            stream: "s".into(),
            writer: "w".into(),
            epoch: 1,
        };
        // (two days of event time: the first's row left out, the second's in its own)
        let day = 86_400_000_000;
        let big = [b'x'; 4000];
        let b = Batch::encode(&log, 0, &[(1, &big[..]), (2 * day, b"x")]).unwrap();
        assert!(node.append(1, b).await.is_success());
        node.export_pass_at(crate::store::now_ms()).await.unwrap();
        let files = live_files(&url).await.unwrap();
        assert!(files[0].contains("dt=1970-01-03"), "{files:?}");
    }

    /// Why: a long name is charged once a row and once each value the reader builds with it.
    #[test]
    fn a_long_name_is_charged_the_row_and_each_value() {
        let cols: Vec<Column> = (0..4)
            .map(|i| Column {
                name: format!("{i}{}", "n".repeat(99)),
                from: Source::Json("/n".into()),
                kind: Kind::List,
            })
            .collect();
        let values = vec![
            Some(Val::List(vec!["a".into(), "b".into(), "c".into()])),
            Some(Val::Map(vec![
                ("k".into(), Some("v".into())),
                ("n".into(), None),
            ])),
            Some(Val::Str("s".into())),
            Some(Val::List(vec![])),
        ];
        let rows = [row(vec![], values)];
        // (100 bytes and 20 of path past the 64 within a value's charge: 56)
        let more = events_bytes(&rows, &cols) - events_bytes(&rows, &[]);
        assert_eq!(more, 56 * (4 + 5 + 2 + 2));
    }

    /// Why: a row charged exactly what one may be is written.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_row_at_its_bound_is_written() {
        let (node, _data, table, url) = node("delta", 100).await;
        let x = node.exporter.as_ref().unwrap();
        append(&node, 0).await;
        let first = un_uri(&live_files(&url).await.unwrap()[0]).unwrap();
        let bytes = std::fs::read(table.path().join(first)).unwrap();
        let one = events_bytes(&rows_of(bytes.into()).unwrap(), &[]);
        x.row_bytes.store(one, Relaxed);
        append(&node, 1).await;
        assert_eq!(rows("delta", &url).await, 2);
        assert_eq!(x.stats.skipped.load(Relaxed), 0);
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
