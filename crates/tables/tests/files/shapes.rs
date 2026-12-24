//! Rows of any schema a table has, as this crate's writer and as the `parquet` crate's write
//! them, and as that crate reads them: the reference both ways.

use bytes::Bytes;
use leader0_tables::schema::{Field, Kind, Physical, Schema};
use leader0_tables::writer::{Cell, Options, Writer};
use parquet::basic::{Compression, Encoding, ZstdLevel};
use parquet::data_type::{BoolType, ByteArray, ByteArrayType, DoubleType, Int32Type, Int64Type};
use parquet::file::properties::{EnabledStatistics, WriterProperties, WriterVersion};
use parquet::file::reader::{FileReader, SerializedFileReader};
use parquet::file::writer::SerializedFileWriter;
use parquet::record::Field as Read;
use parquet::schema::types::ColumnPath;
use std::sync::Arc;

/// A value of a field.
#[derive(Clone, Debug, PartialEq)]
pub enum Datum {
    Null,
    Bool(bool),
    Int(i32),
    Long(i64),
    /// (its bits: a NaN is itself)
    Double(u64),
    Bytes(Vec<u8>),
    Text(String),
    Group(Vec<Datum>),
    Map(Vec<(String, Option<String>)>),
    List(Vec<Option<String>>),
}

pub type Row = Vec<Datum>;

/// Each leaf's cells, by Dremel's levels.
pub fn shred(fields: &[Field], rows: &[Row]) -> Vec<Vec<Cell<Datum>>> {
    let schema = Schema::new("m", fields);
    let mut leaves = vec![vec![]; schema.leaves().len()];
    for row in rows {
        let mut at = 0;
        for (f, d) in fields.iter().zip(row) {
            put(f, Some(d), 0, &mut leaves, &mut at);
        }
    }
    leaves
}

/// `d` (none: a group it is in is not there) at `def` levels defined above it.
fn put(f: &Field, d: Option<&Datum>, def: u8, out: &mut [Vec<Cell<Datum>>], at: &mut usize) {
    let d = d.filter(|d| **d != Datum::Null);
    let there = def + u8::from(f.optional && d.is_some());
    let cell = |rep, def, value| Cell { rep, def, value };
    let mut leaf = |cells: Vec<Cell<Datum>>| {
        out[*at].extend(cells);
        *at += 1;
    };
    // (of a map or a list: each item's value, a level past it if it may be null and is not)
    let items = |v: Option<Vec<Option<&String>>>, nulls: bool| match v {
        None => vec![cell(0, there, None)],
        Some(v) if v.is_empty() => vec![cell(0, there, None)],
        Some(v) => (v.iter().enumerate())
            .map(|(i, v)| {
                let text = v.map(|v| Datum::Text(v.clone()));
                let def = there + 1 + u8::from(nulls && v.is_some());
                cell(u8::from(i > 0), def, text)
            })
            .collect(),
    };
    match (&f.kind, d) {
        (Kind::Group(members), d) => {
            for (i, m) in members.iter().enumerate() {
                let d = match d {
                    Some(Datum::Group(g)) => Some(&g[i]),
                    _ => None,
                };
                put(m, d, there, out, at);
            }
        }
        (Kind::Map, d) => {
            let m = match d {
                Some(Datum::Map(m)) => Some(m),
                _ => None,
            };
            leaf(items(
                m.map(|m| m.iter().map(|(k, _)| Some(k)).collect()),
                false,
            ));
            leaf(items(
                m.map(|m| m.iter().map(|(_, v)| v.as_ref()).collect()),
                true,
            ));
        }
        (Kind::List { nulls }, d) => {
            let l = match d {
                Some(Datum::List(l)) => Some(l.iter().map(Option::as_ref).collect()),
                _ => None,
            };
            leaf(items(l, *nulls));
        }
        (_, d) => leaf(vec![cell(0, there, d.cloned())]),
    }
}

/// `rows` as this crate writes them, each leaf by its options.
pub fn ours(fields: &[Field], rows: &[Row], options: &[Options]) -> anyhow::Result<Bytes> {
    let schema = Schema::new("m", fields);
    let physical: Vec<Physical> = schema.leaves().iter().map(|l| l.physical).collect();
    let mut w = Writer::new(schema, rows.len())?;
    macro_rules! column {
        ($o:expr, $cells:expr, $v:pat => $x:expr) => {
            w.column(
                $o,
                $cells.iter().map(|c| Cell {
                    rep: c.rep,
                    def: c.def,
                    value: c.value.as_ref().map(|v| match v {
                        $v => $x,
                        _ => unreachable!("{v:?}"),
                    }),
                }),
            )?
        };
    }
    for ((cells, physical), &o) in shred(fields, rows).iter().zip(physical).zip(options) {
        match physical {
            Physical::Bool => column!(o, cells, Datum::Bool(v) => *v),
            Physical::Int => column!(o, cells, Datum::Int(v) => *v),
            Physical::Long => column!(o, cells, Datum::Long(v) => *v),
            Physical::Double => column!(o, cells, Datum::Double(v) => f64::from_bits(*v)),
            Physical::Bytes => w.column(
                o,
                cells.iter().map(|c| Cell {
                    rep: c.rep,
                    def: c.def,
                    value: c.value.as_ref().map(bytes),
                }),
            )?,
        }
    }
    Ok(w.finish()?.into())
}

fn bytes(d: &Datum) -> &[u8] {
    match d {
        Datum::Bytes(b) => b,
        Datum::Text(t) => t.as_bytes(),
        _ => unreachable!("{d:?}"),
    }
}

/// The schema as the `parquet` crate's parser reads one.
fn message(fields: &[Field]) -> String {
    fn field(f: &Field, out: &mut String) {
        let many = |name: &str, body: &str| {
            format!("group {} ({name}) {{ REPEATED group {body} }}", f.name)
        };
        let id = f.id.map_or(String::new(), |id| format!(" = {id}"));
        let plain = |t: &str| format!("{t} {}{id};", f.name);
        out.push_str(if f.optional { "OPTIONAL " } else { "REQUIRED " });
        out.push_str(&match &f.kind {
            Kind::Bool => plain("BOOLEAN"),
            Kind::Int => plain("INT32"),
            Kind::Long => plain("INT64"),
            Kind::Double => plain("DOUBLE"),
            Kind::Bytes => plain("BYTE_ARRAY"),
            Kind::Text => format!("BYTE_ARRAY {} (UTF8){id};", f.name),
            Kind::Group(members) => {
                let mut s = format!("group {} {{ ", f.name);
                members.iter().for_each(|m| field(m, &mut s));
                s + "}"
            }
            Kind::Map => many(
                "MAP",
                "key_value { REQUIRED BYTE_ARRAY key (UTF8); OPTIONAL BYTE_ARRAY value (UTF8); }",
            ),
            Kind::List { nulls } => {
                let element = if *nulls { "OPTIONAL" } else { "REQUIRED" };
                many(
                    "LIST",
                    &format!("list {{ {element} BYTE_ARRAY element (UTF8); }}"),
                )
            }
        });
        out.push('\n');
    }
    let mut s = "message m {\n".to_string();
    fields.iter().for_each(|f| field(f, &mut s));
    s + "}"
}

/// How the `parquet` crate is to write a file: its pages' version and rows, its row groups' rows.
#[derive(Clone, Copy, Debug)]
pub struct Layout {
    pub v2: bool,
    pub page: usize,
    pub group: usize,
}

/// `rows` as the `parquet` crate writes them, a Bloom filter on each leaf that has one.
pub fn library(fields: &[Field], rows: &[Row], options: &[Options]) -> Bytes {
    let layout = Layout {
        v2: false,
        page: 20_000,
        group: usize::MAX,
    };
    library_as(fields, rows, options, layout)
}

/// ... and laid out as `layout` says.
pub fn library_as(fields: &[Field], rows: &[Row], options: &[Options], layout: Layout) -> Bytes {
    let leaves = Schema::new("m", fields).leaves().to_vec();
    let mut p = WriterProperties::builder()
        .set_statistics_enabled(EnabledStatistics::Chunk)
        // (or a page of version 2 past its dictionary has an encoding of deltas)
        .set_encoding(Encoding::PLAIN)
        .set_write_batch_size(1)
        .set_data_page_row_count_limit(layout.page)
        .set_writer_version(match layout.v2 {
            true => WriterVersion::PARQUET_2_0,
            false => WriterVersion::PARQUET_1_0,
        });
    for (l, o) in leaves.iter().zip(options) {
        let codec = match o.zstd {
            Some(_) => Compression::ZSTD(ZstdLevel::try_new(1).unwrap()),
            None => Compression::UNCOMPRESSED,
        };
        let path = ColumnPath::new(l.path.clone());
        p = p.set_column_compression(path, codec);
    }
    for (l, _) in leaves.iter().zip(options).filter(|(_, o)| o.bloom) {
        let path = ColumnPath::new(l.path.clone());
        p = p
            .set_column_bloom_filter_enabled(path.clone(), true)
            .set_column_bloom_filter_max_ndv(path, rows.len().max(1) as u64);
    }
    let schema = parquet::schema::parser::parse_message_type(&message(fields)).unwrap();
    let mut w = SerializedFileWriter::new(vec![], Arc::new(schema), Arc::new(p.build())).unwrap();
    // (no rows: a group of none, as this crate has it)
    let groups = match rows.is_empty() {
        true => vec![rows],
        false => rows.chunks(layout.group).collect(),
    };
    for rows in groups {
        let mut g = w.next_row_group().unwrap();
        for (cells, l) in shred(fields, rows).iter().zip(&leaves) {
            let mut col = g.next_column().unwrap().unwrap();
            let defs: Vec<i16> = cells.iter().map(|c| c.def.into()).collect();
            let reps: Vec<i16> = cells.iter().map(|c| c.rep.into()).collect();
            let (defs, reps) = (Some(&defs[..]), Some(&reps[..]));
            let there = cells.iter().filter_map(|c| c.value.as_ref());
            macro_rules! write {
                ($t:ty, $v:pat => $x:expr) => {{
                    let v: Vec<_> = there
                        .map(|v| match v {
                            $v => $x,
                            _ => unreachable!(),
                        })
                        .collect();
                    col.typed::<$t>().write_batch(&v, defs, reps).unwrap();
                }};
            }
            match l.physical {
                Physical::Bool => write!(BoolType, Datum::Bool(v) => *v),
                Physical::Int => write!(Int32Type, Datum::Int(v) => *v),
                Physical::Long => write!(Int64Type, Datum::Long(v) => *v),
                Physical::Double => write!(DoubleType, Datum::Double(v) => f64::from_bits(*v)),
                Physical::Bytes => {
                    let v: Vec<ByteArray> = there.map(|v| bytes(v).to_vec().into()).collect();
                    (col.typed::<ByteArrayType>().write_batch(&v, defs, reps)).unwrap();
                }
            }
            col.close().unwrap();
        }
        g.close().unwrap();
    }
    w.into_inner().unwrap().into()
}

/// The rows of a file as the `parquet` crate reads them.
pub fn read(file: &Bytes) -> Vec<Row> {
    fn datum(f: &Read) -> Datum {
        let text = |f: &Read| match f {
            Read::Null => None,
            Read::Str(s) => Some(s.clone()),
            f => panic!("{f:?}"),
        };
        match f {
            Read::Null => Datum::Null,
            Read::Bool(v) => Datum::Bool(*v),
            Read::Int(v) => Datum::Int(*v),
            Read::Long(v) => Datum::Long(*v),
            Read::Double(v) => Datum::Double(v.to_bits()),
            Read::Bytes(v) => Datum::Bytes(v.data().to_vec()),
            Read::Str(v) => Datum::Text(v.clone()),
            Read::Group(r) => Datum::Group(r.get_column_iter().map(|(_, f)| datum(f)).collect()),
            Read::ListInternal(l) => Datum::List(l.elements().iter().map(text).collect()),
            Read::MapInternal(m) => Datum::Map(
                (m.entries().iter())
                    .map(|(k, v)| (text(k).unwrap(), text(v)))
                    .collect(),
            ),
            f => panic!("{f:?}"),
        }
    }
    let r = SerializedFileReader::new(file.clone()).unwrap();
    let rows = r.get_row_iter(None).unwrap();
    rows.map(|r| {
        (r.unwrap().get_column_iter())
            .map(|(_, f)| datum(f))
            .collect()
    })
    .collect()
}
