//! A Parquet file read a column at a time, from bytes anyone may have written: no size, count
//! or offset it says is taken before it is held against the file and against `Limits`.
//!
//! Data pages of version 1 and 2, PLAIN, by a dictionary or (booleans) in runs, stored or
//! compressed by zstd. Anything else is refused by name.

use crate::rle;
use crate::schema::{Kind, Physical};
use crate::thrift::{BINARY, FALSE, I32, I64, LIST, Reader, STRUCT, TRUE};
use crate::writer::{Cell, MAGIC, PLAIN, RLE, RLE_DICTIONARY, UNCOMPRESSED, ZSTD};
use crate::writer::{DATA_PAGE, DICTIONARY_PAGE};
use anyhow::{Context, Result, bail, ensure};
use std::ops::Range;

/// What a file may make its reader do.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// What a page may inflate to.
    pub page: usize,
    /// What the columns read may decode to: their pages and their values.
    pub decoded: u64,
}

/// What a value (or that there is none) is charged besides its bytes, and one of a dictionary's.
pub const VALUE_BYTES: u64 = 32;
/// A path this long or shorter is within a value's charge: a longer one is charged past it, as
/// a caller may build each value with its name.
pub const NAME_BYTES: usize = 64;
/// What a page is charged besides its bytes: empty pages bound too.
const PAGE_CHARGE: u64 = 64;
/// The most elements a schema may have (the tables' have tens), and how deep they may nest.
const ELEMENTS: usize = 4096;
const DEPTH: usize = 64;
/// The most bytes of names a schema may have, each as often as it has groups above it: so
/// often a field's `Kind` repeats it.
const NAMES: usize = 16 << 20;

/// (as `writer` has the others)
const DATA_PAGE_V2: i32 = 3;
/// `RLE_DICTIONARY` as data pages of version 1 first had it, and a dictionary's own then.
const PLAIN_DICTIONARY: i32 = 2;

/// What a leaf stores of a cell.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Value<'a> {
    Bool(bool),
    Int(i32),
    Long(i64),
    Double(f64),
    Bytes(&'a [u8]),
    /// One of a type no table of ours has: there, and not read.
    Other,
}

/// A cell's value as a column of its kind has it, if there is one.
impl<'a> Cell<Value<'a>> {
    pub fn text(&self) -> Result<Option<&'a str>> {
        let bytes = self.bytes()?;
        (bytes.map(std::str::from_utf8).transpose()).context("text that is not UTF-8")
    }

    pub fn bytes(&self) -> Result<Option<&'a [u8]>> {
        match self.value {
            None => Ok(None),
            Some(Value::Bytes(b)) => Ok(Some(b)),
            Some(other) => bail!("a value {other:?}, not a string"),
        }
    }

    pub fn long(&self) -> Result<Option<i64>> {
        match self.value {
            None => Ok(None),
            Some(Value::Long(v)) => Ok(Some(v)),
            Some(other) => bail!("a value {other:?}, not a long"),
        }
    }
}

/// What a schema's element says it is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mark {
    None,
    Text,
    Map,
    List,
    /// (a date, a decimal, ...)
    Other,
}

/// An element of the schema, in the footer's order: a group's before its members'.
#[derive(Clone, Debug)]
struct Node<'a> {
    name: &'a str,
    /// Its physical type's code (none: a group).
    physical: Option<i32>,
    mark: Mark,
    /// (0 required, 1 optional, 2 repeated)
    repetition: i32,
    children: usize,
    /// The levels at which it is there.
    def: u8,
    rep: u8,
    /// Its members end before this element.
    end: usize,
    /// Its first leaf.
    leaf: usize,
}

/// A leaf, a column of the file.
#[derive(Clone, Copy, Debug)]
struct Leaf {
    node: usize,
    /// (none: a type no table of ours has)
    physical: Option<Physical>,
    /// What each of its cells is charged.
    cell: u64,
}

/// A row group: its rows, and where each column's chunk is.
struct Group {
    rows: usize,
    chunks: Vec<Chunk>,
}

struct Chunk {
    at: Range<usize>,
    codec: i32,
}

/// A file, its footer read.
pub struct File<'a> {
    bytes: &'a [u8],
    nodes: Vec<Node<'a>>,
    leaves: Vec<Leaf>,
    groups: Vec<Group>,
    rows: usize,
    limits: Limits,
    left: u64,
}

/// A field of the file's schema, at its top or in a group.
#[derive(Clone, Debug, PartialEq)]
pub struct Field<'a> {
    pub name: &'a str,
    /// What it holds, if it is of a kind a table of ours has.
    pub kind: Option<Kind>,
    /// The definition level at which it is there.
    pub def: u8,
    /// Its leaves.
    pub leaves: Range<usize>,
    /// A group's own fields (of one that is no list, no map and not repeated).
    pub members: Vec<Field<'a>>,
}

impl<'a> File<'a> {
    pub fn open(bytes: &'a [u8], limits: Limits) -> Result<File<'a>> {
        let footer = footer(bytes).context("not a Parquet file, or a cut one")?;
        let mut elements = vec![];
        let (mut count, mut own) = (0, 0);
        let mut rows = 0;
        let mut groups = vec![];
        let mut others = false;
        let mut r = Reader::new(footer);
        let read = r.fields(|r, id, t| {
            match (id, t) {
                (2, LIST) => r.structs(|r| {
                    count += 1;
                    let e = element(r)?;
                    own += usize::from(e.physical.is_some());
                    // (past the most, only counted)
                    if count <= ELEMENTS {
                        elements.push(e);
                    }
                    Some(())
                })?,
                (3, I64) => rows = r.size()?,
                (4, LIST) => r.structs(|r| {
                    // (as they are read: each is held, and its chunks take bytes of the footer)
                    let g = group(r)?;
                    others |= g.chunks.is_empty() || g.chunks.len() != own;
                    (!others).then(|| groups.push(g))
                })?,
                _ => return Some(false),
            }
            Some(true)
        });
        ensure!(
            count <= ELEMENTS,
            "a Parquet schema of {count} elements, past the {ELEMENTS} it can have"
        );
        ensure!(others || read.is_some(), "a damaged Parquet footer");
        let (nodes, leaves) = tree(elements)?;
        ensure!(
            !others,
            "a Parquet row group whose columns are not its schema's"
        );
        // (chunks that overlap would have the same bytes read as often as they are named)
        let chunks = groups.iter().flat_map(|g: &Group| &g.chunks);
        let stored = chunks.fold(0usize, |n, c| n.saturating_add(c.at.len()));
        ensure!(
            stored <= bytes.len(),
            "a Parquet file whose column chunks are longer than it"
        );
        let held = (groups.iter()).try_fold(0usize, |n, g| n.checked_add(g.rows));
        ensure!(
            held == Some(rows),
            "a Parquet file whose row groups' rows are not its own"
        );
        Ok(File {
            bytes,
            nodes,
            leaves,
            groups,
            rows,
            limits,
            left: limits.decoded,
        })
    }

    /// A leaf's name after those of the groups it is in.
    fn path(&self, leaf: usize) -> String {
        let node = self.leaves[leaf].node;
        let own = self.nodes[1..=node].iter().filter(|n| n.end > node);
        own.map(|n| n.name).collect::<Vec<_>>().join(".")
    }

    /// How many rows it says it has: each column that is read is held to it (`column`).
    pub fn rows(&self) -> usize {
        self.rows
    }

    /// The schema's fields.
    pub fn fields(&self) -> Vec<Field<'a>> {
        self.members(0).map(|n| self.field(n)).collect()
    }

    /// The elements in the group `node`.
    fn members(&self, node: usize) -> impl Iterator<Item = usize> {
        let end = self.nodes[node].end;
        let first = Some(node + 1).filter(move |&n| n < end);
        std::iter::successors(first, move |&n| {
            Some(self.nodes[n].end).filter(move |&n| n < end)
        })
    }

    /// (recursion: a group a level, `DEPTH`)
    fn field(&self, node: usize) -> Field<'a> {
        let n = &self.nodes[node];
        let members = match (n.physical, n.mark) {
            (None, Mark::None) if n.repetition != REPEATED => {
                self.members(node).map(|m| self.field(m)).collect()
            }
            _ => vec![],
        };
        let end = (self.nodes.get(n.end)).map_or(self.leaves.len(), |n| n.leaf);
        Field {
            name: n.name,
            kind: self.kind(node, &members),
            def: n.def,
            leaves: n.leaf..end,
            members,
        }
    }

    /// (`of`: a group's members)
    fn kind(&self, node: usize, of: &[Field<'a>]) -> Option<Kind> {
        let n = &self.nodes[node];
        if n.repetition == REPEATED {
            return None;
        }
        if n.physical.is_some() {
            return self.scalar(node);
        }
        let mut members = self.members(node);
        if n.mark == Mark::None {
            let field = |(f, m): (&Field<'a>, usize)| {
                Some(crate::schema::Field {
                    optional: self.nodes[m].repetition == OPTIONAL,
                    ..crate::schema::Field::required(f.name, f.kind.clone()?)
                })
            };
            let fields = of.iter().zip(members).map(field).collect::<Option<_>>();
            return fields.map(Kind::Group);
        }
        // (a list's or a map's one member, repeated)
        let items = members.next().filter(|_| members.next().is_none())?;
        (self.nodes[items].repetition == REPEATED).then_some(())?;
        let of: Vec<usize> = self.members(items).collect();
        let text = |m: usize| self.scalar(m) == Some(Kind::Text);
        let once = |m: usize| self.nodes[m].repetition != REPEATED;
        let nulls = |m: usize| self.nodes[m].repetition == OPTIONAL;
        match (n.mark, &of[..]) {
            (Mark::Map, &[k, v]) if text(k) && !nulls(k) && once(k) && text(v) && once(v) => {
                Some(Kind::Map)
            }
            (Mark::List, &[e]) if text(e) && once(e) => Some(Kind::List { nulls: nulls(e) }),
            // (as writers had a list first: its element is what is repeated)
            (Mark::List, &[]) if text(items) => Some(Kind::List { nulls: false }),
            _ => None,
        }
    }

    fn scalar(&self, node: usize) -> Option<Kind> {
        let n = &self.nodes[node];
        Some(match (physical(n.physical?)?, n.mark) {
            (Physical::Bool, Mark::None) => Kind::Bool,
            (Physical::Int, Mark::None) => Kind::Int,
            (Physical::Long, Mark::None) => Kind::Long,
            (Physical::Double, Mark::None) => Kind::Double,
            (Physical::Bytes, Mark::None) => Kind::Bytes,
            (Physical::Bytes, Mark::Text) => Kind::Text,
            _ => return None,
        })
    }

    /// Charges what a caller is to hold of `n` things, `each` bytes, besides their values.
    pub fn charge(&mut self, n: usize, each: u64) -> Result<()> {
        self.take((n as u64).saturating_mul(each))
    }

    /// What is charged against `Limits::decoded`.
    fn take(&mut self, n: u64) -> Result<()> {
        self.left = self.left.checked_sub(n).with_context(|| {
            let bound = self.limits.decoded;
            format!("a file of the table that decodes past the {bound} bytes it may")
        })?;
        Ok(())
    }

    /// Each cell of the leaf `leaf`, in order, with the row it is of. (A page and a dictionary
    /// are held at once, no more.)
    pub fn column(
        &mut self,
        leaf: usize,
        mut each: impl FnMut(usize, Cell<Value<'_>>) -> Result<()>,
    ) -> Result<()> {
        let mut first = 0;
        for group in 0..self.groups.len() {
            let rows = self.groups[group].rows;
            let mut n = 0;
            let mut cell = |c: Cell<Value<'_>>| {
                n += usize::from(c.rep == 0);
                ensure!(n > 0, "a column that begins within a row");
                ensure!(n <= rows, "a column of more rows than its file");
                each(first + n - 1, c)
            };
            let read = self.chunk(group, leaf, &mut cell).and_then(|()| {
                ensure!(n == rows, "a column of {n} rows in a row group of {rows}");
                Ok(())
            });
            read.with_context(|| format!("column {}", self.path(leaf)))?;
            first += rows;
        }
        Ok(())
    }

    fn chunk(
        &mut self,
        group: usize,
        leaf: usize,
        each: &mut impl FnMut(Cell<Value<'_>>) -> Result<()>,
    ) -> Result<()> {
        let Chunk { at, codec } = &self.groups[group].chunks[leaf];
        let codec = *codec;
        let mut chunk = (self.bytes.get(at.clone())).context("a column chunk outside the file")?;
        let leaf = self.leaves[leaf];
        let (max_rep, max_def) = {
            let n = &self.nodes[leaf.node];
            (n.rep, n.def)
        };
        let mut zstd = zstd::bulk::Decompressor::new()?;
        let mut buffer = vec![];
        let mut dictionary: Option<Dictionary> = None;
        while !chunk.is_empty() {
            let mut r = Reader::new(chunk);
            let h = page_header(&mut r).context("a page header this node does not read")?;
            let (body, rest) = usize::try_from(h.compressed)
                .ok()
                .and_then(|n| r.rest().split_at_checked(n))
                .context("a page longer than what is left of its column chunk")?;
            chunk = rest;
            let page = self.limits.page;
            let raw = (usize::try_from(h.uncompressed).ok())
                .filter(|&n| n <= page)
                .with_context(|| {
                    let says = h.uncompressed;
                    format!("a page that says it inflates to {says} bytes, past the {page} it may")
                })?;
            let values = u32::try_from(h.values).context("a page of a negative count of values")?;
            let cells = u64::from(values).saturating_mul(leaf.cell);
            self.take(PAGE_CHARGE + raw as u64)?;
            self.take(cells)?;
            // (a page of version 2: its levels first, never compressed)
            let levels = h
                .levels
                .iter()
                .try_fold(0, |n, &l| Some(n + usize::try_from(l).ok()?));
            let levels = levels.filter(|&n| n <= raw && n <= body.len());
            let levels = levels.context("a damaged data page")?;
            let (levels, body) = body.split_at(levels);
            let raw = raw - levels.len();
            let mut page = match codec {
                _ if raw == 0 => &[][..],
                ZSTD if !h.stored => {
                    buffer.clear();
                    buffer.reserve(raw);
                    zstd.decompress_to_buffer(body, &mut buffer)
                        .context("a damaged page")?;
                    &buffer[..]
                }
                UNCOMPRESSED | ZSTD => body,
                other => bail!(
                    "a page compressed by {}, which this node does not read",
                    (CODECS.get(other as usize)).unwrap_or(&"an unknown codec")
                ),
            };
            ensure!(page.len() == raw, "a page that is not as long as it says");
            if h.kind == DICTIONARY_PAGE {
                ensure!(
                    dictionary.is_none(),
                    "a column chunk of two dictionary pages"
                );
                let plain = matches!(h.encoding, PLAIN | PLAIN_DICTIONARY);
                ensure!(plain, "a dictionary of encoding {}", h.encoding);
                dictionary = Some(Dictionary::new(leaf.physical, page, values).with_context(
                    || {
                        format!(
                            "a damaged dictionary page, of {raw} bytes that say they are \
                             {values} values"
                        )
                    },
                )?);
                continue;
            }
            let (reps, defs) = if h.kind == DATA_PAGE_V2 {
                levels.split_at(h.levels[0] as usize)
            } else {
                // (of a column that has none, a writer may say any encoding)
                for (max, of) in [(max_def, h.packed[0]), (max_rep, h.packed[1])] {
                    ensure!(max == 0 || of == RLE, "a page's levels of encoding {of}");
                }
                let mut of = |max: u8| match max {
                    0 => Some(&[][..]),
                    _ => {
                        let (n, rest) = page.split_first_chunk::<4>()?;
                        let (own, rest) = rest.split_at_checked(u32::from_le_bytes(*n) as usize)?;
                        page = rest;
                        Some(own)
                    }
                };
                (of(max_rep).zip(of(max_def))).context("a damaged data page")?
            };
            let level = |bytes, max: u8| {
                rle::Values::new(bytes, rle::width(max.into())).filter(|_| max > 0)
            };
            let (mut reps, mut defs) = (level(reps, max_rep), level(defs, max_def));
            let mut stored = Stored::new(leaf.physical, h.encoding, page, dictionary.as_ref())?;
            for _ in 0..values {
                let next = |l: &mut Option<rle::Values<'_>>, max: u8| match l {
                    None => Some(0),
                    Some(l) => l.next().filter(|&l| l <= max.into()).map(|l| l as u8),
                };
                let (rep, def) = next(&mut reps, max_rep)
                    .zip(next(&mut defs, max_def))
                    .context("a page whose levels are damaged")?;
                let value = if def == max_def {
                    let v = stored.next().context("a page whose values are damaged")?;
                    if let (Value::Bytes(b), Stored::Indexed(..)) = (v, &stored) {
                        // (a dictionary's: as often as it is said)
                        self.take(b.len() as u64)?;
                    }
                    Some(v)
                } else {
                    None
                };
                each(Cell { rep, def, value })?;
            }
        }
        Ok(())
    }
}

const OPTIONAL: i32 = 1;
const REPEATED: i32 = 2;
const CODECS: [&str; 8] = [
    "nothing", "snappy", "gzip", "lzo", "brotli", "lz4", "zstd", "lz4_raw",
];

/// The type of code `code`, if a table of ours has it.
fn physical(code: i32) -> Option<Physical> {
    use Physical::{Bool, Bytes, Double, Int, Long};
    [Bool, Int, Long, Double, Bytes]
        .into_iter()
        .find(|&p| p as i32 == code)
}

/// The footer's bytes, of a file that is Parquet by both its ends.
fn footer(file: &[u8]) -> Option<&[u8]> {
    let file = file.strip_prefix(MAGIC)?.strip_suffix(MAGIC)?;
    let (file, len) = file.split_last_chunk::<4>()?;
    let at = file.len().checked_sub(u32::from_le_bytes(*len) as usize)?;
    file.get(at..)
}

/// A `SchemaElement`: its levels are yet to be counted (`tree`).
fn element<'a>(r: &mut Reader<'a>) -> Option<Node<'a>> {
    let mut n = Node {
        name: "",
        physical: None,
        mark: Mark::None,
        repetition: 0,
        children: 0,
        def: 0,
        rep: 0,
        end: 0,
        leaf: 0,
    };
    let mut logical = None;
    r.fields(|r, id, t| {
        match (id, t) {
            (1, I32) => n.physical = Some(r.i32()?),
            (3, I32) => n.repetition = r.i32().filter(|r| (0..=REPEATED).contains(r))?,
            (4, BINARY) => n.name = r.text()?,
            (5, I32) => n.children = r.size()?,
            (6, I32) => {
                n.mark = match r.i32()? {
                    0 => Mark::Text,
                    // (and as a map's entries were marked first)
                    1 | 2 => Mark::Map,
                    3 => Mark::List,
                    // (a signed integer of its own type's bits)
                    17 | 18 => Mark::None,
                    _ => Mark::Other,
                }
            }
            // (a union: the one field that is there)
            (10, STRUCT) => r.fields(|_, id, _| {
                logical = Some(match id {
                    1 => Mark::Text,
                    2 => Mark::Map,
                    3 => Mark::List,
                    // (an integer: what it is, the converted type says too)
                    10 => return Some(false),
                    _ => Mark::Other,
                });
                Some(false)
            })?,
            _ => return Some(false),
        }
        Some(true)
    })?;
    if n.mark == Mark::None {
        n.mark = logical.unwrap_or(Mark::None);
    }
    Some(n)
}

/// The elements as a tree: each one's levels and where its members end, and the leaves.
fn tree(mut nodes: Vec<Node<'_>>) -> Result<(Vec<Node<'_>>, Vec<Leaf>)> {
    let mut leaves = vec![];
    let mut names = 0;
    // (the groups that are open: each its element, the members it is yet to have, its path's
    // length)
    let mut open: Vec<(usize, usize, usize)> = vec![];
    for i in 0..nodes.len() {
        let (def, rep, path) = match open.last_mut() {
            Some((group, left, path)) => {
                *left -= 1;
                (nodes[*group].def, nodes[*group].rep, *path)
            }
            None => {
                ensure!(i == 0, "a Parquet schema of two roots");
                nodes[0].repetition = 0;
                (0, 0, 0)
            }
        };
        let n = &mut nodes[i];
        n.def = def + u8::from(n.repetition != 0);
        n.rep = rep + u8::from(n.repetition == REPEATED);
        n.leaf = leaves.len();
        n.end = i + 1;
        let path = path + n.name.len() + 1;
        names += n.name.len() * open.len();
        ensure!(
            names <= NAMES,
            "a Parquet schema of more than {NAMES} bytes of names"
        );
        ensure!(
            i == 0 || n.children > 0 || n.physical.is_some(),
            "a Parquet schema with a group of no members"
        );
        if let Some(code) = n.physical {
            ensure!(
                i > 0 && n.children == 0,
                "a Parquet schema's leaf that has members"
            );
            leaves.push(Leaf {
                node: i,
                physical: physical(code),
                cell: VALUE_BYTES + path.saturating_sub(NAME_BYTES) as u64,
            });
        }
        open.push((i, n.children, path));
        ensure!(
            open.len() <= DEPTH + 1,
            "a Parquet schema nested past the {DEPTH} levels it can be"
        );
        while let Some(&(group, 0, _)) = open.last() {
            nodes[group].end = i + 1;
            open.pop();
        }
    }
    ensure!(
        open.is_empty() && !nodes.is_empty(),
        "a Parquet schema that ends within a group"
    );
    Ok((nodes, leaves))
}

/// A `RowGroup`.
fn group(r: &mut Reader<'_>) -> Option<Group> {
    let mut g = Group {
        rows: 0,
        chunks: vec![],
    };
    r.fields(|r, id, t| {
        match (id, t) {
            (1, LIST) => r.structs(|r| {
                g.chunks.push(chunk(r)?);
                Some(())
            })?,
            (3, I64) => g.rows = r.size()?,
            _ => return Some(false),
        }
        Some(true)
    })?;
    Some(g)
}

/// A `ColumnChunk`.
fn chunk(r: &mut Reader<'_>) -> Option<Chunk> {
    let (mut data, mut dictionary, mut len, mut codec) = (None, None, None, None);
    r.fields(|r, id, t| {
        match (id, t) {
            // (a chunk in a file of its own)
            (1, BINARY) => return None,
            (3, STRUCT) => r.fields(|r, id, t| {
                match (id, t) {
                    (4, I32) => codec = Some(r.i32()?),
                    (7, I64) => len = Some(r.size()?),
                    (9, I64) => data = Some(r.size()?),
                    (11, I64) => dictionary = Some(r.size()?),
                    _ => return Some(false),
                }
                Some(true)
            })?,
            _ => return Some(false),
        }
        Some(true)
    })?;
    // (some writers say 0 for a dictionary that is not there)
    let at = dictionary.filter(|&at| at > 0).or(data)?;
    Some(Chunk {
        at: at..at.checked_add(len?)?,
        codec: codec?,
    })
}

/// What a page's header says.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Page {
    kind: i32,
    uncompressed: i32,
    compressed: i32,
    values: i32,
    encoding: i32,
    /// What a page of version 2 has before its values: the repetition levels' bytes, and the
    /// definition levels'; and whether its values are not compressed.
    levels: [i32; 2],
    stored: bool,
    /// The encodings of a page of version 1's definition and repetition levels.
    packed: [i32; 2],
}

/// A `PageHeader`, of a data page or a dictionary's.
fn page_header(r: &mut Reader<'_>) -> Option<Page> {
    let mut h = Page {
        packed: [RLE; 2],
        ..Page::default()
    };
    let (mut kind, mut compressed, mut uncompressed) = (None, None, None);
    // (its own header's kind, values and encoding)
    let (mut own, mut values, mut encoding) = (None, None, None);
    r.fields(|r, id, t| {
        match (id, t) {
            (1, I32) => kind = Some(r.i32()?),
            (2, I32) => uncompressed = Some(r.i32()?),
            (3, I32) => compressed = Some(r.i32()?),
            (5 | 7 | 8, STRUCT) => {
                own.is_none().then_some(())?;
                own = Some(match id {
                    5 => DATA_PAGE,
                    7 => DICTIONARY_PAGE,
                    _ => DATA_PAGE_V2,
                });
                r.fields(|r, field, t| {
                    match (id, field, t) {
                        (_, 1, I32) => values = Some(r.i32()?),
                        (5 | 7, 2, I32) | (8, 4, I32) => encoding = Some(r.i32()?),
                        (5, 3, I32) => h.packed[0] = r.i32()?,
                        (5, 4, I32) => h.packed[1] = r.i32()?,
                        (8, 5, I32) => h.levels[1] = r.i32()?,
                        (8, 6, I32) => h.levels[0] = r.i32()?,
                        (8, 7, TRUE | FALSE) => h.stored = t == FALSE,
                        _ => return Some(false),
                    }
                    Some(true)
                })?;
            }
            _ => return Some(false),
        }
        Some(true)
    })?;
    h.kind = kind.filter(|&k| own == Some(k))?;
    (h.uncompressed, h.compressed) = (uncompressed?, compressed?);
    (h.values, h.encoding) = (values?, encoding?);
    Some(h)
}

/// The next PLAIN value of `page`, its `n`th.
#[inline]
fn plain<'a>(physical: Physical, page: &mut &'a [u8], n: usize) -> Option<Value<'a>> {
    fn first<const N: usize>(page: &mut &[u8]) -> Option<[u8; N]> {
        let (v, rest) = page.split_first_chunk::<N>()?;
        *page = rest;
        Some(*v)
    }
    Some(match physical {
        Physical::Bool => Value::Bool(page.get(n / 8)? >> (n % 8) & 1 == 1),
        Physical::Int => Value::Int(i32::from_le_bytes(first(page)?)),
        Physical::Long => Value::Long(i64::from_le_bytes(first(page)?)),
        Physical::Double => Value::Double(f64::from_le_bytes(first(page)?)),
        Physical::Bytes => {
            let len = u32::from_le_bytes(first(page)?) as usize;
            let (v, rest) = page.split_at_checked(len)?;
            *page = rest;
            Value::Bytes(v)
        }
    })
}

/// A chunk's dictionary: its page, and where in it each value is.
struct Dictionary {
    page: Vec<u8>,
    at: Vec<u32>,
    physical: Option<Physical>,
}

impl Dictionary {
    fn new(physical: Option<Physical>, page: &[u8], values: u32) -> Option<Dictionary> {
        let mut at = vec![];
        if let Some(p) = physical {
            (p != Physical::Bool).then_some(())?;
            let mut rest = page;
            for _ in 0..values {
                // (within a page, whose size is an i32)
                at.push((page.len() - rest.len()) as u32);
                plain(p, &mut rest, 0)?;
            }
        }
        Some(Dictionary {
            page: page.to_vec(),
            at,
            physical,
        })
    }

    fn get(&self, i: u32) -> Option<Value<'_>> {
        let mut page = self.page.get(*self.at.get(i as usize)? as usize..)?;
        plain(self.physical?, &mut page, 0)
    }
}

/// A data page's values as they are stored.
enum Stored<'a> {
    Plain(Physical, &'a [u8], usize),
    Indexed(&'a Dictionary, rle::Values<'a>),
    Runs(rle::Values<'a>),
    /// (of a type that is not read)
    Other,
}

impl<'a> Stored<'a> {
    fn new(
        physical: Option<Physical>,
        encoding: i32,
        page: &'a [u8],
        dictionary: Option<&'a Dictionary>,
    ) -> Result<Stored<'a>> {
        let Some(physical) = physical else {
            return Ok(Stored::Other);
        };
        Ok(match encoding {
            PLAIN => Stored::Plain(physical, page, 0),
            // (a page of nulls alone may have nothing, not a width either)
            PLAIN_DICTIONARY | RLE_DICTIONARY => {
                let dictionary = dictionary.context("a page of indices before its dictionary")?;
                let (width, indices) = page.split_first().unwrap_or((&0, &[]));
                let indices = rle::Values::new(indices, (*width).into());
                Stored::Indexed(dictionary, indices.context("indices of too many bits")?)
            }
            RLE if physical == Physical::Bool => {
                // (its bytes' length first)
                let runs = page.get(4..).and_then(|p| rle::Values::new(p, 1));
                Stored::Runs(runs.context("a damaged data page")?)
            }
            other => bail!("a page of encoding {other}, which this node does not read"),
        })
    }

    #[inline]
    fn next(&mut self) -> Option<Value<'a>> {
        match self {
            Stored::Plain(physical, page, n) => {
                *n += 1;
                plain(*physical, page, *n - 1)
            }
            Stored::Indexed(dictionary, indices) => dictionary.get(indices.next()?),
            Stored::Runs(runs) => Some(Value::Bool(runs.next()? == 1)),
            Stored::Other => Some(Value::Other),
        }
    }
}

#[cfg(test)]
mod props {
    use super::*;
    use crate::thrift::{Fields, put_struct};
    use proptest::prelude::*;

    const LIMITS: Limits = Limits {
        page: 1000,
        decoded: 100_000,
    };
    /// (0 required, 2 repeated)
    const SCHEMA: Element = (Some(6), 0, 0);
    /// An element: its type, its repetition, its members.
    type Element = (Option<i32>, i32, i32);

    /// A file of one row group of `rows` rows, its schema `root` and then `elements`, whose
    /// leaves are each the column chunk `pages`, `len` bytes of `codec`.
    fn file(elements: &[Element], rows: i64, pages: &[u8], len: usize, codec: i32) -> Vec<u8> {
        let mut out = [MAGIC, pages].concat();
        let at = out.len();
        let leaves = elements.iter().filter(|e| e.0.is_some()).count();
        put_struct(&mut out, |f| {
            f.structs(2, elements.iter(), |f, &(physical, repetition, members)| {
                physical.into_iter().for_each(|p| f.i32(1, p));
                f.i32(3, repetition);
                f.binary(4, b"c");
                f.i32(5, members);
            });
            f.i64(3, rows);
            f.structs(4, std::iter::once(()), |f, ()| {
                f.structs(1, 0..leaves, |f, _| {
                    f.fields(3, |f| {
                        f.i32(4, codec);
                        f.i64(7, len as i64);
                        f.i64(9, 4);
                    });
                });
                f.i64(3, rows);
            });
        });
        let len = (out.len() - at) as u32;
        out.extend(len.to_le_bytes());
        out.extend(MAGIC);
        out
    }

    /// A page: its header, as `of` says it, and `body`.
    fn page(
        kind: i32,
        raw: i64,
        len: i64,
        of: impl FnOnce(&mut Fields<'_>),
        body: &[u8],
    ) -> Vec<u8> {
        let mut out = vec![];
        put_struct(&mut out, |f| {
            f.i32(1, kind);
            f.i32(2, raw as i32);
            f.i32(3, len as i32);
            let id = [5, 6, 7, 8][kind as usize];
            f.fields(id, of);
        });
        [&out, body].concat()
    }

    /// (a data page's own header, version 1)
    fn data(values: i32, encoding: i32) -> impl FnOnce(&mut Fields<'_>) {
        move |f| {
            f.i32(1, values);
            f.i32(2, encoding);
            f.i32(3, RLE);
            f.i32(4, RLE);
        }
    }

    fn dictionary(values: i32) -> impl FnOnce(&mut Fields<'_>) {
        move |f| {
            f.i32(1, values);
            f.i32(2, PLAIN);
        }
    }

    /// The column's strings, and nulls as "-".
    fn read(file: &[u8], limits: Limits) -> Result<Vec<String>> {
        let mut out = vec![];
        File::open(file, limits)?.column(0, |_, c| {
            out.push(match c.value {
                Some(Value::Bytes(b)) => String::from_utf8(b.to_vec())?,
                Some(v) => format!("{v:?}"),
                None => "-".into(),
            });
            Ok(())
        })?;
        Ok(out)
    }

    fn one(pages: &[u8], rows: i64) -> Vec<u8> {
        file(
            &[(None, 0, 1), SCHEMA],
            rows,
            pages,
            pages.len(),
            UNCOMPRESSED,
        )
    }

    fn refused(file: &[u8], why: &str) {
        let e = format!("{:#}", read(file, LIMITS).unwrap_err());
        assert!(e.contains(why), "{e}, not {why}");
    }

    const X: &[u8] = b"\x01\0\0\0x";

    /// Why: a reader that takes what a page's header says allocates it: 2 GiB from a file of a
    /// hundred bytes, 64 GB from a dictionary's count. Each lie is refused by name, before
    /// anything is done by it.
    #[test]
    fn a_page_whose_header_lies_is_refused() {
        let max = i64::from(i32::MAX);
        assert_eq!(
            read(&one(&page(0, 5, 5, data(1, 0), X), 1), LIMITS).unwrap(),
            ["x"]
        );
        for (raw, len, values, why) in [
            (
                max,
                5,
                1,
                "says it inflates to 2147483647 bytes, past the 1000",
            ),
            (-1, 5, 1, "past the 1000"),
            (5, max, 1, "longer than what is left"),
            (5, -1, 1, "longer than what is left"),
            (6, 5, 1, "not as long as it says"),
            (4, 5, 1, "not as long as it says"),
            (5, 5, -1, "negative count"),
            (5, 5, i32::MAX, "decodes past the 100000 bytes"),
            (5, 5, 2, "values are damaged"),
            (5, 5, 0, "a column of 0 rows in a row group of 1"),
        ] {
            refused(&one(&page(0, raw, len, data(values, 0), X), 1), why);
        }
        refused(&one(&page(0, 5, 5, data(1, 5), X), 1), "encoding 5");
        // (its column by its whole name: a group's members are named alike, `key` and `value`)
        let bad = page(0, 5, 5, data(1, 5), X);
        let within = [
            (None, 0, 3),
            (None, 0, 1),
            SCHEMA,
            (None, 0, 1),
            SCHEMA,
            SCHEMA,
        ];
        let e = read(&file(&within[..], 1, &bad, 0, 0), LIMITS).unwrap_err();
        assert!(format!("{e:#}").starts_with("column c.c: "), "{e:#}");
        let e = read(&one(&bad, 1), LIMITS).unwrap_err();
        assert!(format!("{e:#}").starts_with("column c: "), "{e:#}");
        refused(&one(&page(0, 5, 5, data(1, RLE), X), 1), "encoding 3");
        refused(&one(&page(1, 5, 5, data(1, 0), X), 1), "a page header");
        refused(&one(&[0x15], 1), "a page header");
        refused(
            &one(&page(0, 5, 5, data(1, 8), X), 1),
            "before its dictionary",
        );
        let of = |values| page(2, 5, 5, dictionary(values), X);
        for values in [2, 3000] {
            refused(&one(&of(values), 1), "a damaged dictionary page");
        }
        refused(&one(&of(i32::MAX), 1), "decodes past");
        refused(&one(&[of(1), of(1)].concat(), 1), "two dictionary pages");
        let two = [page(0, 5, 5, data(1, 0), X), page(0, 5, 5, data(1, 0), X)].concat();
        refused(&one(&two, 1), "more rows than its file");
        assert_eq!(read(&one(&two, 2), LIMITS).unwrap(), ["x", "x"]);
    }

    /// Why: a writer of version 2 may have booleans in runs, their bytes' length first; and a
    /// value is what its column says, so one asked for as another is no null.
    #[test]
    fn booleans_in_runs_are_read_and_a_value_of_another_kind_is_refused() {
        let of = |body: &[u8], encoding| {
            let n = body.len() as i64;
            let p = page(0, n, n, data(3, encoding), body);
            file(&[(None, 0, 1), (Some(0), 0, 0)], 3, &p, p.len(), 0)
        };
        // (two alike, then three packed)
        let runs = of(&[4, 0, 0, 0, 4, 1, 3, 0b010], RLE);
        let all = ["Bool(true)", "Bool(true)", "Bool(false)"];
        assert_eq!(read(&runs, LIMITS).unwrap(), all);
        assert_eq!(read(&of(&[0b011], PLAIN), LIMITS).unwrap(), all);
        refused(&of(&[4, 0, 0], RLE), "a damaged data page");
        refused(&of(&[2, 0, 0, 0, 4, 1], RLE), "values are damaged");
        let of = |value| Cell {
            rep: 0,
            def: 1,
            value,
        };
        assert_eq!(of(None).long().unwrap(), None);
        assert_eq!(of(Some(Value::Long(7))).long().unwrap(), Some(7));
        let e = of(Some(Value::Bool(true))).long().unwrap_err().to_string();
        assert!(e.contains("not a long"), "{e}");
        let e = of(Some(Value::Long(7))).text().unwrap_err().to_string();
        assert!(e.contains("not a string"), "{e}");
    }

    /// Why (independent review): parquet-mr says of a column's levels that there are none of
    /// that they are packed bits (4), so every checkpoint Spark wrote was refused. Where there
    /// are levels, packed bits are not read.
    #[test]
    fn levels_a_column_has_not_may_be_of_any_encoding() {
        let own = |of: [i32; 2]| {
            move |f: &mut Fields<'_>| {
                let all = [1, PLAIN, of[0], of[1]];
                all.into_iter().zip(1..).for_each(|(v, id)| f.i32(id, v));
            }
        };
        let flat = page(0, 5, 5, own([4, 4]), X);
        assert_eq!(read(&one(&flat, 1), LIMITS).unwrap(), ["x"]);
        // (an optional column's definition levels, then a repeated one's of either)
        let of = |repetition, levels, body: &[u8]| {
            let n = body.len() as i64;
            let p = page(0, n, n, own(levels), body);
            file(&[(None, 0, 1), (Some(6), repetition, 0)], 1, &p, p.len(), 0)
        };
        let level = [2, 0, 0, 0, 2, 1];
        let optional = [&level[..], X].concat();
        assert_eq!(read(&of(1, [RLE, 4], &optional), LIMITS).unwrap(), ["x"]);
        refused(&of(1, [4, RLE], &optional), "levels of encoding 4");
        let repeated = [&[2, 0, 0, 0, 2, 0], &level[..], X].concat();
        assert_eq!(read(&of(2, [RLE, RLE], &repeated), LIMITS).unwrap(), ["x"]);
        refused(&of(2, [RLE, 4], &repeated), "levels of encoding 4");
        refused(&of(2, [4, RLE], &repeated), "levels of encoding 4");
    }

    /// Why (independent review): what a footer says is held in memory, and a few bytes of it
    /// said much: a row group of one byte, a name every group above it repeats, and chunks that
    /// are each the same bytes, whose page headers were then read as often.
    #[test]
    fn a_footer_that_says_more_than_it_has_is_refused() {
        let of = |groups: usize, columns: usize| {
            let mut out = MAGIC.to_vec();
            let p = page(0, 0, 0, data(0, 0), &[]);
            out.extend(&p);
            let at = out.len();
            put_struct(&mut out, |f| {
                f.structs(2, [None, Some(6)].into_iter(), |f, physical| {
                    physical.into_iter().for_each(|p| f.i32(1, p));
                    f.binary(4, b"c");
                    f.i32(5, i32::from(physical.is_none()));
                });
                f.i64(3, 0);
                f.structs(4, 0..groups, |f, _| {
                    f.structs(1, 0..columns, |f, _| {
                        f.fields(3, |f| {
                            f.i32(4, 0);
                            f.i64(7, p.len() as i64);
                            f.i64(9, 4);
                        });
                    });
                });
            });
            let len = (out.len() - at) as u32;
            out.extend(len.to_le_bytes());
            out.extend(MAGIC);
            out
        };
        assert!(read(&of(1, 1), LIMITS).unwrap().is_empty());
        refused(&of(100, 1), "column chunks are longer than it");
        for columns in [0, 2] {
            refused(&of(1, columns), "whose columns are not its schema's");
        }
        // (a group of nothing: no column of it is charged for its name)
        let empty = [(None, 0, 2), SCHEMA, (None, 1, 0)];
        refused(&file(&empty, 0, &[], 0, 0), "a group of no members");
        let name = "n".repeat(NAMES / DEPTH);
        let nested = |groups: usize| {
            let group = Node {
                name: &name,
                children: 1,
                ..blank()
            };
            let mut nodes = vec![group; groups];
            nodes.push(Node {
                physical: Some(6),
                ..blank()
            });
            tree(nodes).map(drop)
        };
        nested(4).unwrap();
        let e = nested(DEPTH).unwrap_err().to_string();
        assert!(e.contains("bytes of names"), "{e}");
    }

    /// Why (independent review): a caller holds more of a row than its cells' charge, so it
    /// charges the rows before it makes them.
    #[test]
    fn a_caller_s_charge_is_of_the_file_s_bound() {
        let file = one(&page(0, 5, 5, data(1, 0), X), 1);
        let mut f = File::open(&file, LIMITS).unwrap();
        f.charge(1, LIMITS.decoded).unwrap();
        for (n, each) in [(1, 1), (usize::MAX, 2)] {
            let e = f.charge(n, each).unwrap_err().to_string();
            assert!(e.contains("decodes past the 100000 bytes"), "{e}");
        }
    }

    /// Why: a header lacking what the reader goes by, or of two kinds, is no header.
    #[test]
    fn a_page_header_has_each_of_its_fields_once() {
        let header = |ids: &[i16], own: &[i16], inner: &[i16]| {
            let mut out = vec![];
            put_struct(&mut out, |f| {
                ids.iter().for_each(|&id| f.i32(id, 0));
                for &id in own {
                    f.fields(id, |f| inner.iter().for_each(|&id| f.i32(id, 3)));
                }
            });
            page_header(&mut Reader::new(&out))
        };
        let h = header(&[1, 2, 3], &[5], &[1, 2]).unwrap();
        assert_eq!((h.values, h.encoding), (3, 3));
        for (ids, own, inner) in [
            (&[2, 3][..], &[5][..], &[1, 2][..]),
            (&[1, 3], &[5], &[1, 2]),
            (&[1, 2], &[5], &[1, 2]),
            (&[1, 2, 3], &[], &[]),
            (&[1, 2, 3], &[5], &[1]),
            (&[1, 2, 3], &[5], &[2]),
            // (of another kind, and of two)
            (&[1, 2, 3], &[7], &[1, 2]),
            (&[1, 2, 3], &[5, 7], &[1, 2]),
        ] {
            assert_eq!(header(ids, own, inner), None, "{ids:?} {own:?} {inner:?}");
        }
    }

    /// Why: a page of version 2 has its levels before its values and never compressed, and its
    /// lengths are not to be believed either.
    #[test]
    fn a_page_of_version_2_has_its_levels_apart() {
        // (three cells of a repeated column, of two rows: x, x; then none)
        let reps = [3, 0b010];
        let defs = [3, 0b011];
        let values = [X, X].concat();
        let own = |reps: i32, defs: i32, stored: Option<bool>| {
            move |f: &mut Fields<'_>| {
                for (id, v) in [(1, 3), (2, 1), (3, 2), (4, 0), (5, defs), (6, reps)] {
                    f.i32(id, v);
                }
                stored.into_iter().for_each(|s| f.bool(7, !s));
            }
        };
        let schema = [(None, 0, 1), (Some(6), 2, 0)];
        let packed = zstd::bulk::compress(&values, 1).unwrap();
        for (codec, stored, body) in [
            (UNCOMPRESSED, None, &values),
            (ZSTD, Some(true), &values),
            (ZSTD, Some(false), &packed),
            (ZSTD, None, &packed),
        ] {
            let body = [&reps[..], &defs, body].concat();
            let file = |of: (i32, i32)| {
                let p = page(3, 14, body.len() as i64, own(of.0, of.1, stored), &body);
                file(&schema, 2, &p, p.len(), codec)
            };
            assert_eq!(read(&file((2, 2)), LIMITS).unwrap(), ["x", "x", "-"]);
            for bad in [(-1, 5), (5, -1), (15, 0), (0, 15), (i32::MAX, i32::MAX)] {
                refused(&file(bad), "a damaged data page");
            }
            refused(&file((1, 3)), "levels are damaged");
        }
    }

    /// Why: a level past its column's would be a value where there is none.
    #[test]
    fn levels_are_held_to_their_column() {
        let schema = [(None, 0, 1), (Some(6), 1, 0)];
        let of = |levels: &[u8]| {
            let len = (levels.len() as u32).to_le_bytes();
            let body = [&len, levels, X].concat();
            let n = body.len();
            let p = page(0, n as i64, n as i64, data(2, 0), &body);
            file(&schema, 2, &p, p.len(), UNCOMPRESSED)
        };
        assert_eq!(read(&of(&[3, 0b10]), LIMITS).unwrap(), ["-", "x"]);
        assert_eq!(read(&of(&[2, 0, 2, 1]), LIMITS).unwrap(), ["-", "x"]);
        // (one level for two cells, a level of 2, none)
        for bad in [&[2, 0][..], &[2, 0, 2, 2], &[]] {
            refused(&of(bad), "levels are damaged");
        }
        let long = page(0, 5, 5, data(2, 0), &[2, 0, 0, 0, 2]);
        refused(
            &file(&schema, 2, &long, long.len(), 0),
            "a damaged data page",
        );
        // (a repeated column that begins within a row)
        let within = [2, 0, 0, 0, 2, 1, 2, 0, 0, 0, 2, 1];
        let body = [&within[..], X].concat();
        let p = page(0, 17, 17, data(1, 0), &body);
        refused(
            &file(&[(None, 0, 1), (Some(6), 2, 0)], 1, &p, p.len(), 0),
            "begins within a row",
        );
    }

    /// Why: a list or a map of another writer's is one by its shape, and what is not of a kind
    /// a table of ours has is said to be none, never read as one.
    #[test]
    fn a_field_s_kind_is_its_shape_s() {
        // (type, repetition, members, converted type)
        let kind = |elements: &[(Option<i32>, i32, i32, Option<i32>)]| {
            let mut out = MAGIC.to_vec();
            put_struct(&mut out, |f| {
                let root = (None, 0, 1, None);
                let elements = std::iter::once(&root).chain(elements).collect::<Vec<_>>();
                f.structs(2, elements.into_iter(), |f, &(p, r, n, c)| {
                    p.into_iter().for_each(|p| f.i32(1, p));
                    f.i32(3, r);
                    f.i32(5, n);
                    c.into_iter().for_each(|c| f.i32(6, c));
                });
                f.structs(4, std::iter::empty::<()>(), |_, ()| ());
            });
            let len = (out.len() - 4) as u32;
            out.extend(len.to_le_bytes());
            out.extend(MAGIC);
            let f = File::open(&out, LIMITS).unwrap();
            f.fields()[0].kind.clone()
        };
        let (text, group) = (|r| (Some(6), r, 0, Some(0)), |r, n, c| (None, r, n, c));
        assert_eq!(kind(&[text(0)]), Some(Kind::Text));
        assert_eq!(kind(&[(Some(2), 0, 0, Some(18))]), Some(Kind::Long));
        // (a list three deep, whatever its groups' names; one two deep)
        let list = |nulls| Some(Kind::List { nulls });
        assert_eq!(
            kind(&[group(1, 1, Some(3)), group(2, 1, None), text(1)]),
            list(true)
        );
        assert_eq!(
            kind(&[group(1, 1, Some(3)), group(2, 1, None), text(0)]),
            list(false)
        );
        assert_eq!(kind(&[group(1, 1, Some(3)), text(2)]), list(false));
        let map = |mark| kind(&[group(1, 1, Some(mark)), group(2, 2, None), text(0), text(1)]);
        assert_eq!((map(1), map(2)), (Some(Kind::Map), Some(Kind::Map)));
        for none in [
            // (a decimal, a float, a time, a repeated string)
            &[(Some(6), 0, 0, Some(5))][..],
            &[(Some(4), 0, 0, None)],
            &[(Some(2), 0, 0, Some(9))],
            &[text(2)],
            // (a list of numbers, of two members, of a group not repeated, of repeated text)
            &[
                group(1, 1, Some(3)),
                group(2, 1, None),
                (Some(2), 0, 0, None),
            ],
            &[group(1, 1, Some(3)), group(2, 2, None), text(0), text(0)],
            &[group(1, 1, Some(3)), group(0, 1, None), text(0)],
            &[group(1, 1, Some(3)), group(2, 1, None), text(2)],
            // (a map whose key may be null, or is repeated; of a value repeated; of two)
            &[group(1, 1, Some(1)), group(2, 2, None), text(1), text(1)],
            &[group(1, 1, Some(1)), group(2, 2, None), text(2), text(1)],
            &[group(1, 1, Some(1)), group(2, 2, None), text(0), text(2)],
            &[
                group(1, 2, Some(1)),
                group(2, 2, None),
                text(0),
                text(1),
                text(0),
            ],
            &[
                group(1, 1, Some(1)),
                group(2, 2, None),
                text(0),
                (Some(6), 1, 0, None),
            ],
            // (a group with one of them)
            &[group(1, 1, None), text(2)],
        ] {
            assert_eq!(kind(none), None, "{none:?}");
        }
    }

    /// Why: a schema's nesting is a recursion where its kinds are read, and its elements are
    /// allocated: a footer of 700 KB nested 100000 groups. Each is bounded, and a schema that
    /// is no tree refused.
    #[test]
    fn a_schema_is_held_to_its_bounds() {
        let open = |elements: &[Element]| {
            let file = file(elements, 0, &[], 0, 0);
            File::open(&file, LIMITS)
                .map(|f| f.fields().len())
                .map_err(|e| format!("{e:#}"))
        };
        let nested = |n| [vec![(None, 0, 1); n], vec![SCHEMA]].concat();
        assert_eq!(open(&nested(DEPTH)), Ok(1));
        for n in [DEPTH + 1, 1000] {
            assert!(open(&nested(n)).unwrap_err().contains("nested past the 64"));
        }
        let wide = |n: usize| [vec![(None, 0, n as i32)], vec![SCHEMA; n]].concat();
        assert_eq!(open(&wide(ELEMENTS - 1)), Ok(ELEMENTS - 1));
        assert!(
            open(&wide(ELEMENTS))
                .unwrap_err()
                .contains("schema of 4097 elements")
        );
        for (bad, why) in [
            (&[][..], "ends within a group"),
            (&[(None, 0, 1)], "ends within a group"),
            (&[(None, 0, 1), SCHEMA, SCHEMA], "two roots"),
            (&[SCHEMA], "leaf that has members"),
            (
                &[(None, 0, 1), (Some(6), 0, 1), SCHEMA],
                "leaf that has members",
            ),
            (&[(None, 0, 1), (Some(6), 3, 0)], "damaged Parquet footer"),
        ] {
            let e = open(bad).unwrap_err();
            assert!(e.contains(why), "{e}, not {why}");
        }
    }

    /// Why: a chunk outside its file, one of a codec that is not read and a file that is not
    /// one are each refused by name: an operator reads which.
    #[test]
    fn a_file_s_ends_and_chunks_are_held_to_it() {
        let p = page(0, 5, 5, data(1, 0), X);
        let schema = [(None, 0, 1), SCHEMA];
        let of = |len, codec| file(&schema, 1, &p, len, codec);
        let n = of(p.len(), 0).len();
        refused(&of(n - 2, 0), "outside the file");
        refused(&of(n + 1000, 0), "longer than it");
        refused(&of(p.len(), 1), "compressed by snappy");
        refused(&of(p.len(), 99), "compressed by an unknown codec");
        refused(&of(p.len(), ZSTD), "a damaged page");
        let good = of(p.len(), 0);
        for at in [0, 3, good.len() - 5, good.len() - 4, good.len() - 1] {
            let mut bad = good.clone();
            bad[at] ^= 0x80;
            refused(&bad, "not a Parquet file");
        }
        for short in [&b""[..], b"PAR1", b"PAR1PAR1", b"PAR1\0\0\0\0PAR"] {
            refused(short, "not a Parquet file");
        }
        refused(b"PAR1\0\0\0\0PAR1", "a damaged Parquet footer");
    }

    /// Why: what a file decodes to is not its size: a dictionary's one long string a thousand
    /// times over is a file of a few bytes, and so are a billion nulls.
    #[test]
    fn a_file_that_decodes_past_its_bound_is_refused() {
        let long = [&300u32.to_le_bytes()[..], &[b'x'; 300]].concat();
        let dictionary = page(2, 304, 304, dictionary(1), &long);
        // (`n` times index 0, of no bits)
        let mut runs = vec![0];
        rle::put(&mut runs, &[0u32; 200], 0);
        let n = runs.len() as i64;
        let pages = [dictionary, page(0, n, n, data(200, 8), &runs)].concat();
        let file = one(&pages, 200);
        // (two pages, 201 values and 200 times 300 bytes)
        let all = 2 * PAGE_CHARGE + 304 + n as u64 + 201 * VALUE_BYTES + 200 * 300;
        let at = |decoded| read(&file, Limits { decoded, ..LIMITS });
        assert_eq!(at(all).unwrap().len(), 200);
        let e = format!("{:#}", at(all - 1).unwrap_err());
        assert!(
            e.contains(&format!("decodes past the {} bytes", all - 1)),
            "{e}"
        );
        // (a long name is charged a value)
        let mut nodes = vec![];
        for (physical, name) in [(None, "r"), (Some(6), NAME.as_str())] {
            nodes.push(Node {
                name,
                children: usize::from(physical.is_none()),
                physical,
                ..blank()
            });
        }
        let (_, leaves) = tree(nodes).unwrap();
        assert_eq!(leaves[0].cell, VALUE_BYTES + (2 + 100 + 1) - 64);
    }

    static NAME: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| "n".repeat(100));

    fn blank() -> Node<'static> {
        element(&mut Reader::new(&[0])).unwrap()
    }

    proptest! {
        /// Why: every byte of a file is anyone's: any bytes as a footer or a chunk are read or
        /// refused, without a panic.
        #[test]
        fn any_bytes_are_read_or_refused(
            footer in prop::collection::vec(any::<u8>(), 0..200),
            pages in prop::collection::vec(any::<u8>(), 0..200),
            physical in 0..8,
            repetition in 0..3,
        ) {
            let len = (footer.len() as u32).to_le_bytes();
            let _ = read(&[MAGIC, &footer[..], &len, MAGIC].concat(), LIMITS);
            let schema = [(None, 0, 1), (Some(physical), repetition, 0)];
            let _ = read(&file(&schema, 1, &pages, pages.len(), 0), LIMITS);
        }
    }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// A value of any type, of any bytes up to 8: no panic, and it is within them.
    #[kani::proof]
    fn any_value_ends_within_its_page() {
        let b: [u8; 8] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= b.len());
        let mut page = &b[..len];
        let Some(p) = physical(kani::any()) else {
            return;
        };
        let n: usize = kani::any();
        if let Some(Value::Bytes(v)) = plain(p, &mut page, n) {
            assert!(v.len() + page.len() + 4 == len);
        }
    }

    /// The ends of a file of any bytes up to 16: no panic, and a footer is within them.
    #[kani::proof]
    #[kani::unwind(18)]
    fn any_file_s_footer_is_within_it() {
        let b: [u8; 16] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= b.len());
        if let Some(f) = footer(&b[..len]) {
            assert!(f.len() + 12 <= len);
        }
    }
}
