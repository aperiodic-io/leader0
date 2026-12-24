//! A Parquet file of one row group, written a column at a time from borrowed values: a page is
//! compressed as soon as it is full, so what a write holds past its input is a page, a
//! dictionary with an index a cell it stands for, and the file.
//!
//! Data pages are of version 1, their values PLAIN or by a dictionary (`RLE_DICTIONARY`), their
//! levels RLE; each column chunk has its statistics, and a Bloom filter where one is asked for.

use crate::bloom::Bloom;
use crate::rle;
use crate::schema::{Leaf, Physical, Schema};
use crate::thrift::{Fields, put_struct};
use anyhow::{Context, Result, ensure};
use std::collections::HashMap;
use std::hash::{BuildHasher, Hash, Hasher, RandomState};
use xxhash_rust::xxh3::xxh3_64_with_seed;

/// What a page holds of values before it is written, unless its column says another.
pub const PAGE_BYTES: usize = 1 << 20;
/// ... and of rows: one of nulls alone has no bytes.
const PAGE_ROWS: usize = 1 << 17;
/// What a dictionary holds before it is written, to the end of the row that fills it: values
/// past it are PLAIN.
const DICTIONARY_BYTES: usize = 1 << 20;
/// The most a statistic takes: a longer value is cut to a bound of it.
const STATISTIC_BYTES: usize = 64;
pub(crate) const MAGIC: &[u8; 4] = b"PAR1";
/// (`<application> version <version>`: a reader that cannot parse it drops the statistics)
const CREATED_BY: &str = concat!("leader0 version ", env!("CARGO_PKG_VERSION"));

/// Parquet's `Encoding`, `PageType` and `CompressionCodec`.
pub(crate) const PLAIN: i32 = 0;
pub(crate) const RLE: i32 = 3;
pub(crate) const RLE_DICTIONARY: i32 = 8;
pub(crate) const DATA_PAGE: i32 = 0;
pub(crate) const DICTIONARY_PAGE: i32 = 2;
pub(crate) const UNCOMPRESSED: i32 = 0;
pub(crate) const ZSTD: i32 = 6;

/// How a column is written.
#[derive(Clone, Copy, Debug)]
pub struct Options {
    /// zstd's level, or none: not compressed.
    pub zstd: Option<i32>,
    /// What a page holds of values before it is written.
    pub page: usize,
    /// Whether a dictionary is tried. Of a value a row, one only costs.
    pub dictionary: bool,
    pub bloom: bool,
}

/// One value of a leaf, or that there is none, at its levels (`Leaf::rep`, `Leaf::def`).
#[derive(Clone, Copy, Debug)]
pub struct Cell<V> {
    pub rep: u8,
    pub def: u8,
    pub value: Option<V>,
}

impl<V> Cell<V> {
    /// A required column's value.
    pub fn of(value: V) -> Cell<V> {
        Cell {
            rep: 0,
            def: 0,
            value: Some(value),
        }
    }

    /// An optional column's.
    pub fn maybe(value: Option<V>) -> Cell<V> {
        Cell {
            rep: 0,
            def: u8::from(value.is_some()),
            value,
        }
    }

    /// A row's cells of a list's or a map's leaf: its `items`', or one that says it has none
    /// (at `def`, the definition level of an empty one) or is itself not there (0). An item is a
    /// level deeper, and one that may be null (`nulls`) deeper by another where it is not.
    pub fn items<I: ExactSizeIterator<Item = Option<V>>>(
        items: Option<I>,
        def: u8,
        nulls: bool,
    ) -> impl Iterator<Item = Cell<V>> {
        let none = match &items {
            None => Some(0),
            Some(i) if i.len() == 0 => Some(def),
            Some(_) => None,
        };
        let none = none.map(|def| Cell {
            rep: 0,
            def,
            value: None,
        });
        let items = items.into_iter().flatten().enumerate();
        none.into_iter().chain(items.map(move |(i, value)| Cell {
            rep: u8::from(i > 0),
            def: def + 1 + u8::from(nulls && value.is_some()),
            value,
        }))
    }
}

/// A value of a leaf, as PLAIN stores it.
pub trait Value: Copy {
    const PHYSICAL: Physical;
    /// Whether a dictionary may hold it: of booleans, no reader but one takes one.
    const DICTIONARY: bool = true;
    /// What says that two are the same bytes.
    type Key: Copy + Eq + Hash;
    fn key(self) -> Self::Key;
    /// Appends it to a page that holds `n` values.
    fn put(self, page: &mut Vec<u8>, n: usize);
    /// What `put` appends.
    fn bytes(self) -> usize;
    /// Its bytes as a statistic (and a Bloom filter) has them.
    fn with<T>(self, f: impl FnOnce(&[u8]) -> T) -> T;
    /// Whether it sorts before `other`.
    fn before(self, other: Self) -> bool;
    /// Itself as the least and the greatest of a column (none: a column that holds it has
    /// neither).
    fn bounds(self) -> Option<(Self, Self)> {
        Some((self, self))
    }
}

macro_rules! fixed {
    ($t:ty, $physical:ident) => {
        impl Value for $t {
            const PHYSICAL: Physical = Physical::$physical;
            type Key = $t;
            fn key(self) -> $t {
                self
            }
            fn put(self, page: &mut Vec<u8>, _: usize) {
                page.extend_from_slice(&self.to_le_bytes());
            }
            fn bytes(self) -> usize {
                size_of::<$t>()
            }
            fn with<T>(self, f: impl FnOnce(&[u8]) -> T) -> T {
                f(&self.to_le_bytes())
            }
            fn before(self, other: $t) -> bool {
                self < other
            }
        }
    };
}
fixed!(i32, Int);
fixed!(i64, Long);

impl Value for f64 {
    const PHYSICAL: Physical = Physical::Double;
    type Key = u64;
    fn key(self) -> u64 {
        self.to_bits()
    }
    fn put(self, page: &mut Vec<u8>, _: usize) {
        page.extend_from_slice(&self.to_le_bytes());
    }
    fn bytes(self) -> usize {
        8
    }
    fn with<T>(self, f: impl FnOnce(&[u8]) -> T) -> T {
        f(&self.to_le_bytes())
    }
    fn before(self, other: f64) -> bool {
        self < other
    }
    /// (a zero may be either; a NaN is above every number to some engines, and Parquet has no
    /// bound be one)
    fn bounds(self) -> Option<(f64, f64)> {
        match self {
            v if v.is_nan() => None,
            0.0 => Some((-0.0, 0.0)),
            v => Some((v, v)),
        }
    }
}

impl Value for bool {
    const PHYSICAL: Physical = Physical::Bool;
    const DICTIONARY: bool = false;
    type Key = bool;
    fn key(self) -> bool {
        self
    }
    /// (a bit each, the first lowest)
    fn put(self, page: &mut Vec<u8>, n: usize) {
        if n.is_multiple_of(8) {
            page.push(0);
        }
        if let Some(last) = page.last_mut() {
            *last |= u8::from(self) << (n % 8);
        }
    }
    fn bytes(self) -> usize {
        1
    }
    fn with<T>(self, f: impl FnOnce(&[u8]) -> T) -> T {
        f(&[u8::from(self)])
    }
    fn before(self, other: bool) -> bool {
        !self && other
    }
}

impl<'a> Value for &'a [u8] {
    const PHYSICAL: Physical = Physical::Bytes;
    type Key = &'a [u8];
    fn key(self) -> &'a [u8] {
        self
    }
    /// (its length first; one past a `u32` is past a page too, which is refused: `Column::page`)
    fn put(self, page: &mut Vec<u8>, _: usize) {
        page.extend_from_slice(&(self.len() as u32).to_le_bytes());
        page.extend_from_slice(self);
    }
    fn bytes(self) -> usize {
        4 + self.len()
    }
    fn with<T>(self, f: impl FnOnce(&[u8]) -> T) -> T {
        f(self)
    }
    fn before(self, other: &'a [u8]) -> bool {
        self < other
    }
}

/// A dictionary's hashes, seeded once a dictionary (its values are anyone's).
struct Seed(u64);

impl BuildHasher for Seed {
    type Hasher = Xxh3;
    fn build_hasher(&self) -> Xxh3 {
        Xxh3(self.0)
    }
}

struct Xxh3(u64);

impl Hasher for Xxh3 {
    fn write(&mut self, bytes: &[u8]) {
        self.0 = xxh3_64_with_seed(bytes, self.0);
    }
    fn write_usize(&mut self, n: usize) {
        self.0 = self.0.wrapping_add(n as u64);
    }
    fn finish(&self) -> u64 {
        self.0
    }
}

/// What a file's footer says of a column chunk.
struct Chunk {
    dictionary: Option<usize>,
    data: usize,
    /// (its pages' headers and bytes, before and after compression)
    raw: usize,
    stored: usize,
    values: usize,
    nulls: usize,
    /// Its least and greatest, each with whether it is one of the column's own.
    bounds: [Option<(Vec<u8>, bool)>; 2],
    /// Its data pages by a dictionary, and its PLAIN ones.
    pages: [i32; 2],
    codec: i32,
    bloom: Option<Bloom>,
}

/// A column's cells but for their values, which its page's body has.
#[derive(Default)]
struct Levels {
    reps: Vec<u8>,
    defs: Vec<u8>,
    /// (a flat required column's are none: this many)
    n: usize,
}

impl Levels {
    fn push<V>(&mut self, leaf: &Leaf, c: &Cell<V>) {
        if leaf.rep > 0 {
            self.reps.push(c.rep);
        }
        if leaf.def > 0 {
            self.defs.push(c.def);
        }
        self.n += 1;
    }

    fn clear(&mut self) {
        self.reps.clear();
        self.defs.clear();
        self.n = 0;
    }
}

/// A column's first cells as a dictionary would have them: its values, each once, and the
/// index of each cell's.
struct Dictionary<V: Value> {
    of: HashMap<V::Key, u32, Seed>,
    values: Vec<V>,
    cells: Vec<Cell<u32>>,
    /// What the values take in a page of a dictionary, and what every cell's would take PLAIN.
    bytes: usize,
    plain: usize,
    last: Option<(V::Key, u32)>,
}

impl<V: Value> Dictionary<V> {
    fn new() -> Self {
        Dictionary {
            of: HashMap::with_hasher(Seed(RandomState::new().hash_one(0))),
            values: vec![],
            cells: vec![],
            bytes: 0,
            plain: 0,
            last: None,
        }
    }

    /// Takes `c`; whether its value is a new one.
    fn push(&mut self, c: &Cell<V>) -> bool {
        let mut new = false;
        let value = c.value.map(|v| {
            self.plain += v.bytes();
            let key = v.key();
            // (a table's rows are in their streams' order: most are their last one's)
            if let Some((_, i)) = self.last.filter(|(k, _)| *k == key) {
                return i;
            }
            let i = *self.of.entry(key).or_insert_with(|| {
                new = true;
                self.values.push(v);
                self.bytes += v.bytes();
                self.values.len() as u32 - 1
            });
            self.last = Some((key, i));
            i
        });
        self.cells.push(Cell {
            rep: c.rep,
            def: c.def,
            value,
        });
        new
    }

    /// The bits of an index.
    fn width(&self) -> u32 {
        rle::width(self.values.len().saturating_sub(1) as u32)
    }

    /// Whether it and its indices take less than the values as they are.
    fn pays(&self) -> bool {
        self.bytes + self.cells.len() * self.width() as usize / 8 < self.plain
    }
}

/// The file as it is written.
struct Out {
    file: Vec<u8>,
    zstd: zstd::bulk::Compressor<'static>,
    /// (a page's levels and values as they are compressed, and its compressed bytes)
    raw: Vec<u8>,
    packed: Vec<u8>,
}

/// The columns of a file, one after the other (`column`), then the file (`finish`).
pub struct Writer {
    schema: Schema,
    rows: usize,
    chunks: Vec<Chunk>,
    out: Out,
}

impl Writer {
    /// A file of `rows` rows.
    pub fn new(schema: Schema, rows: usize) -> Result<Writer> {
        Ok(Writer {
            schema,
            rows,
            chunks: vec![],
            out: Out {
                file: MAGIC.to_vec(),
                zstd: zstd::bulk::Compressor::new(0)?,
                raw: vec![],
                packed: vec![],
            },
        })
    }

    /// The next leaf's column, all of it.
    pub fn column<V: Value>(
        &mut self,
        options: Options,
        cells: impl Iterator<Item = Cell<V>>,
    ) -> Result<()> {
        let leaf = (self.schema.leaves.get(self.chunks.len())).context("a column of no leaf")?;
        let chunk = write_column(&mut self.out, leaf, self.rows, options, cells)
            .with_context(|| format!("column {}", leaf.path.join(".")))?;
        self.chunks.push(chunk);
        Ok(())
    }

    /// The file.
    pub fn finish(self) -> Result<Vec<u8>> {
        let Writer {
            schema,
            rows,
            chunks,
            out,
        } = self;
        let mut file = out.file;
        ensure!(
            chunks.len() == schema.leaves.len(),
            "a file of {} columns, its schema of {}",
            chunks.len(),
            schema.leaves.len()
        );
        let mut placed = vec![];
        for mut c in chunks {
            let bloom = c.bloom.take().map(|b| {
                let at = file.len();
                b.put(&mut file);
                (at, file.len() - at)
            });
            placed.push((c, bloom));
        }
        let footer = file.len();
        put_struct(&mut file, |f| {
            f.i32(1, 1);
            f.structs(2, schema.elements.iter(), |f, e| e.put(f));
            f.i64(3, rows as i64);
            f.structs(4, std::iter::once(()), |f, ()| {
                f.structs(
                    1,
                    placed.iter().zip(&schema.leaves),
                    |f, ((c, bloom), leaf)| {
                        f.i64(2, 0);
                        f.fields(3, |f| chunk_metadata(f, c, *bloom, leaf));
                    },
                );
                f.i64(2, placed.iter().map(|(c, _)| c.raw as i64).sum());
                f.i64(3, rows as i64);
                f.i64(5, MAGIC.len() as i64);
                f.i64(6, placed.iter().map(|(c, _)| c.stored as i64).sum());
                f.i16(7, 0);
            });
            f.binary(6, CREATED_BY.as_bytes());
            // (every column's statistics are in its type's own order)
            f.structs(7, placed.iter(), |f, _| f.fields(1, |_| ()));
        });
        let len = u32::try_from(file.len() - footer).context("a footer past its length")?;
        file.extend_from_slice(&len.to_le_bytes());
        file.extend_from_slice(MAGIC);
        Ok(file)
    }
}

/// `ColumnMetaData`.
fn chunk_metadata(f: &mut Fields<'_>, c: &Chunk, bloom: Option<(usize, usize)>, leaf: &Leaf) {
    let [indexed, plain] = c.pages;
    f.i32(1, leaf.physical as i32);
    let mut encodings = vec![PLAIN, RLE];
    encodings.extend(c.dictionary.map(|_| RLE_DICTIONARY));
    f.i32s(2, encodings.into_iter());
    f.binaries(3, leaf.path.iter().map(|p| p.as_bytes()));
    f.i32(4, c.codec);
    f.i64(5, c.values as i64);
    f.i64(6, c.raw as i64);
    f.i64(7, c.stored as i64);
    f.i64(9, c.data as i64);
    if let Some(at) = c.dictionary {
        f.i64(11, at as i64);
    }
    f.fields(12, |f| {
        f.i64(3, c.nulls as i64);
        let [least, most] = &c.bounds;
        for (id, bound) in [(5, most), (6, least)] {
            if let Some((v, _)) = bound {
                f.binary(id, v);
            }
        }
        for (id, bound) in [(7, most), (8, least)] {
            if let Some((_, exact)) = bound {
                f.bool(id, *exact);
            }
        }
    });
    let pages = [
        (DICTIONARY_PAGE, PLAIN, i32::from(c.dictionary.is_some())),
        (DATA_PAGE, RLE_DICTIONARY, indexed),
        (DATA_PAGE, PLAIN, plain),
    ];
    let pages: Vec<_> = pages.into_iter().filter(|p| p.2 > 0).collect();
    f.structs(13, pages.into_iter(), |f, (page, encoding, n)| {
        f.i32(1, page);
        f.i32(2, encoding);
        f.i32(3, n);
    });
    if let Some((at, len)) = bloom {
        f.i64(14, at as i64);
        f.i32(15, len as i32);
    }
}

fn write_column<V: Value>(
    out: &mut Out,
    leaf: &Leaf,
    rows: usize,
    options: Options,
    cells: impl Iterator<Item = Cell<V>>,
) -> Result<Chunk> {
    ensure!(
        leaf.physical == V::PHYSICAL,
        "{:?} values in a column of {:?}",
        V::PHYSICAL,
        leaf.physical
    );
    if let Some(level) = options.zstd {
        out.zstd.set_compression_level(level)?;
    }
    let mut c = Column {
        chunk: Chunk {
            dictionary: None,
            data: out.file.len(),
            raw: 0,
            stored: 0,
            values: 0,
            nulls: 0,
            bounds: [None, None],
            pages: [0; 2],
            codec: options.zstd.map_or(UNCOMPRESSED, |_| ZSTD),
            bloom: options.bloom.then(|| Bloom::new(rows)),
        },
        out,
        leaf,
        options,
        rows: 0,
        bounds: None,
        bounded: true,
        levels: Levels::default(),
        body: vec![],
        values: 0,
    };
    let mut cells = cells.peekable();
    if options.dictionary && V::DICTIONARY {
        let mut d = Dictionary::new();
        // (to a row's end)
        while let Some(cell) = cells.next_if(|c| d.bytes < DICTIONARY_BYTES || c.rep > 0) {
            c.check(&cell)?;
            if d.push(&cell)
                && let Some(v) = cell.value
            {
                c.note(v);
            }
        }
        if d.pays() {
            c.indexed(&d)?;
        } else {
            for i in d.cells {
                c.plain(&Cell {
                    rep: i.rep,
                    def: i.def,
                    value: i.value.map(|i| d.values[i as usize]),
                })?;
            }
        }
    }
    for cell in cells {
        c.check(&cell)?;
        if let Some(v) = cell.value {
            c.note(v);
        }
        c.plain(&cell)?;
    }
    c.end()?;
    ensure!(
        c.rows == rows,
        "a column of {} rows in a file of {rows}",
        c.rows
    );
    if let Some((least, most)) = c.bounds.filter(|_| c.bounded) {
        c.chunk.bounds = [
            least.with(|b| bound(b, leaf.text, false)),
            most.with(|b| bound(b, leaf.text, true)),
        ];
    }
    Ok(c.chunk)
}

/// A column as it is written.
struct Column<'a, V> {
    out: &'a mut Out,
    leaf: &'a Leaf,
    options: Options,
    chunk: Chunk,
    rows: usize,
    bounds: Option<(V, V)>,
    /// Whether they are of all of its values (`Value::bounds`).
    bounded: bool,
    /// Its PLAIN page as it fills: the levels, the values and how many.
    levels: Levels,
    body: Vec<u8>,
    values: usize,
}

impl<V: Value> Column<'_, V> {
    /// A cell, held to its column's levels and counted.
    fn check(&mut self, c: &Cell<V>) -> Result<()> {
        ensure!(
            c.rep <= self.leaf.rep
                && c.def <= self.leaf.def
                && c.value.is_some() == (c.def == self.leaf.def),
            "a value at levels {} and {}, not its column's",
            c.rep,
            c.def
        );
        self.rows += usize::from(c.rep == 0);
        ensure!(self.rows > 0, "a column that begins within a row");
        self.chunk.values += 1;
        self.chunk.nulls += usize::from(c.value.is_none());
        Ok(())
    }

    /// A value of the column, in its statistics and its filter.
    fn note(&mut self, v: V) {
        if let Some(b) = &mut self.chunk.bloom {
            v.with(|v| b.insert(v));
        }
        let Some((least, most)) = v.bounds() else {
            self.bounded = false;
            return;
        };
        let (a, b) = self.bounds.unwrap_or((least, most));
        self.bounds = Some((
            if least.before(a) { least } else { a },
            if b.before(most) { most } else { b },
        ));
    }

    /// A cell in the PLAIN page, the one before it written first if it is full.
    fn plain(&mut self, c: &Cell<V>) -> Result<()> {
        if c.rep == 0 && (self.body.len() >= self.options.page || self.levels.n >= PAGE_ROWS) {
            self.end()?;
        }
        self.levels.push(self.leaf, c);
        if let Some(v) = c.value {
            v.put(&mut self.body, self.values);
            self.values += 1;
        }
        Ok(())
    }

    /// The PLAIN page as it is, written.
    fn end(&mut self) -> Result<()> {
        if self.levels.n > 0 {
            let levels = std::mem::take(&mut self.levels);
            let body = std::mem::take(&mut self.body);
            self.data_page(&levels, PLAIN, &body)?;
            (self.levels, self.body) = (levels, body);
            self.levels.clear();
            self.body.clear();
            self.values = 0;
        }
        Ok(())
    }

    /// The dictionary's page, and its cells' as indices into it.
    fn indexed(&mut self, d: &Dictionary<V>) -> Result<()> {
        let mut body = Vec::with_capacity(d.bytes);
        for (n, v) in d.values.iter().enumerate() {
            v.put(&mut body, n);
        }
        self.chunk.dictionary = Some(self.out.file.len());
        self.page(DICTIONARY_PAGE, &body, |f| {
            f.fields(7, |f| {
                f.i32(1, d.values.len() as i32);
                f.i32(2, PLAIN);
            });
        })?;
        self.chunk.data = self.out.file.len();
        let mut rest = &d.cells[..];
        while !rest.is_empty() {
            let more = rest.iter().skip(PAGE_ROWS).position(|c| c.rep == 0);
            let (page, after) = rest.split_at(more.map_or(rest.len(), |n| PAGE_ROWS + n));
            let mut levels = Levels::default();
            for c in page {
                levels.push(self.leaf, c);
            }
            let indices: Vec<u32> = page.iter().filter_map(|c| c.value).collect();
            body.clear();
            body.push(d.width() as u8);
            rle::put(&mut body, &indices, d.width());
            self.data_page(&levels, RLE_DICTIONARY, &body)?;
            rest = after;
        }
        Ok(())
    }

    fn data_page(&mut self, levels: &Levels, encoding: i32, body: &[u8]) -> Result<()> {
        self.chunk.pages[usize::from(encoding == PLAIN)] += 1;
        let header = |f: &mut Fields<'_>| {
            f.fields(5, |f| {
                f.i32(1, levels.n as i32);
                f.i32(2, encoding);
                f.i32(3, RLE);
                f.i32(4, RLE);
            });
        };
        if self.leaf.def == 0 {
            return self.page(DATA_PAGE, body, header);
        }
        let mut raw = std::mem::take(&mut self.out.raw);
        raw.clear();
        for (levels, most) in [(&levels.reps, self.leaf.rep), (&levels.defs, self.leaf.def)] {
            if most > 0 {
                let at = raw.len();
                raw.extend_from_slice(&[0; 4]);
                rle::put(&mut raw, levels, rle::width(most.into()));
                let len = (raw.len() - at - 4) as u32;
                raw[at..at + 4].copy_from_slice(&len.to_le_bytes());
            }
        }
        raw.extend_from_slice(body);
        let done = self.page(DATA_PAGE, &raw, header);
        self.out.raw = raw;
        done
    }

    /// A page of `raw`, compressed as the column is, after its header (`kind`, its sizes and
    /// what `header` says).
    fn page(&mut self, kind: i32, raw: &[u8], header: impl FnOnce(&mut Fields<'_>)) -> Result<()> {
        let Out {
            file, zstd, packed, ..
        } = &mut *self.out;
        let body = match self.options.zstd {
            Some(_) => {
                packed.clear();
                packed.reserve(zstd::zstd_safe::compress_bound(raw.len()));
                zstd.compress_to_buffer(raw, packed)?;
                &packed[..]
            }
            None => raw,
        };
        let sizes = i32::try_from(raw.len())
            .ok()
            .zip(i32::try_from(body.len()).ok());
        let (raw_len, len) = sizes.context("a page past its size")?;
        let at = file.len();
        put_struct(file, |f| {
            f.i32(1, kind);
            f.i32(2, raw_len);
            f.i32(3, len);
            header(f);
        });
        self.chunk.raw += file.len() - at + raw.len();
        file.extend_from_slice(body);
        self.chunk.stored += file.len() - at;
        Ok(())
    }
}

/// The least or (`most`) the greatest of a column's values as its statistic has it, and whether
/// it is that value: a long one is cut, and a greatest then counted up, so that it still bounds
/// them (none: it cannot be). Text is cut between its characters.
fn bound(v: &[u8], text: bool, most: bool) -> Option<(Vec<u8>, bool)> {
    if v.len() <= STATISTIC_BYTES {
        return Some((v.to_vec(), true));
    }
    let text = if text {
        std::str::from_utf8(v).ok()
    } else {
        None
    };
    let at = match text {
        Some(t) => t.floor_char_boundary(STATISTIC_BYTES),
        None => STATISTIC_BYTES,
    };
    let cut = match text {
        _ if !most => Some(v[..at].to_vec()),
        Some(t) => t[..at].char_indices().rev().find_map(|(i, c)| {
            // (as long as it was, so the bound is no longer than a statistic)
            let up = char::from_u32(c as u32 + 1).filter(|u| u.len_utf8() == c.len_utf8())?;
            let mut s = t[..i].to_string();
            s.push(up);
            Some(s.into_bytes())
        }),
        None => (v[..at].iter().rposition(|&b| b < u8::MAX)).map(|i| {
            let mut b = v[..=i].to_vec();
            b[i] += 1;
            b
        }),
    };
    cut.map(|cut| (cut, false))
}

#[cfg(test)]
mod props {
    use super::*;

    /// Why (mutants): a list that is there, an empty one and none are told apart by its first
    /// cell alone, and a cell too many is a row's item that no one wrote.
    #[test]
    fn a_list_s_cells_say_whether_it_is_there() {
        let of = |items: Option<Vec<Option<i32>>>, nulls| -> Vec<(u8, u8, Option<i32>)> {
            Cell::items(items.map(Vec::into_iter), 1, nulls)
                .map(|c| (c.rep, c.def, c.value))
                .collect()
        };
        assert_eq!(of(None, true), [(0, 0, None)]);
        assert_eq!(of(Some(vec![]), true), [(0, 1, None)]);
        let two = || Some(vec![Some(7), None]);
        assert_eq!(of(two(), true), [(0, 3, Some(7)), (1, 2, None)]);
        assert_eq!(of(Some(vec![Some(7)]), false), [(0, 2, Some(7))]);
    }
}
