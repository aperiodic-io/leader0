//! Avro object container files, as Iceberg's manifests and manifest lists are: written stored,
//! and read stored or deflated from bytes anyone may have written: no length or count they say
//! is taken before it is held against them and against `Limits`.
//!
//! A value is written and read by the schema in its file's own header, so a field this crate
//! knows nothing of is passed over. A schema that refers to a type it named is refused: one that
//! holds itself nests a value as deep as its bytes go, and neither our manifests nor Iceberg's do.

use crate::thrift::{Reader, put_varint, zigzag};
use anyhow::{Context, Result, bail, ensure};
use serde_json::Value as Json;
use std::borrow::Cow;
use std::collections::HashSet;

const MAGIC: &[u8] = b"Obj\x01";
const CUT: &str = "an Avro file cut short, or one that declares more bytes than it has";
/// A block is ended once it holds this many bytes.
const BLOCK: usize = 64 << 10;
/// The most entries a header may have (Iceberg's have under ten), and bytes of its schema
/// (theirs, some thousands).
const HEADER_ENTRIES: usize = 1024;
const SCHEMA_BYTES: usize = 1 << 20;
/// What a value is charged: what one takes in a record, with its field's name.
pub const VALUE_BYTES: u64 = size_of::<(Cow<'_, str>, Value<'_>)>() as u64;

/// What a file may make its reader do.
#[derive(Clone, Copy, Debug)]
pub struct Limits {
    /// What all of its deflated blocks may inflate to.
    pub inflated: usize,
    /// What its values may take, of `VALUE_BYTES` each.
    pub decoded: u64,
}

/// A type, and how its values are stored. (Of a logical type, the one it is stored as.)
#[derive(Clone, Debug, PartialEq)]
enum Schema {
    Null,
    Boolean,
    Int,
    Long,
    Bytes,
    String,
    /// Of so many bytes: a float and a double too.
    Fixed(usize),
    /// Of so many symbols.
    Enum(usize),
    Union(Vec<Schema>),
    Record(Vec<(String, Schema)>),
    Array(Box<Schema>),
    Map(Box<Schema>),
}

/// A value: a union's is its variant's.
#[derive(Clone, Debug, PartialEq)]
pub enum Value<'a> {
    Null,
    Bool(bool),
    /// An int's too.
    Long(i64),
    Bytes(&'a [u8]),
    Text(Cow<'a, str>),
    Record(Vec<(Cow<'a, str>, Value<'a>)>),
    Array(Vec<Value<'a>>),
    /// One of a type no manifest of ours has: there, and not read.
    Other,
}

impl<'a> Value<'a> {
    /// The value there is, or null.
    pub fn maybe(value: Option<Value<'a>>) -> Value<'a> {
        value.unwrap_or(Value::Null)
    }

    pub fn record(fields: Vec<(&'a str, Value<'a>)>) -> Value<'a> {
        Value::Record(fields.into_iter().map(|(n, v)| (n.into(), v)).collect())
    }

    /// A record's field.
    pub fn field(&self, name: &str) -> Result<&Value<'a>> {
        match self {
            Value::Record(fields) => (fields.iter().find(|(n, _)| *n == name))
                .map(|(_, v)| v)
                .with_context(|| format!("an Avro record with no field {name}")),
            _ => bail!("an Avro value that is no record, asked for its {name}"),
        }
    }

    /// A record's number, text, boolean, bytes or items, None where it is null or the record has
    /// no such field (an optional one, that its writer left out).
    pub fn long(&self, name: &str) -> Result<Option<i64>> {
        self.of(name, "a number", |v| match v {
            Value::Long(n) => Some(*n),
            _ => None,
        })
    }

    pub fn text(&self, name: &str) -> Result<Option<&str>> {
        self.of(name, "a string", |v| match v {
            Value::Text(s) => Some(&**s),
            _ => None,
        })
    }

    pub fn bool(&self, name: &str) -> Result<Option<bool>> {
        self.of(name, "a boolean", |v| match v {
            Value::Bool(b) => Some(*b),
            _ => None,
        })
    }

    pub fn bytes(&self, name: &str) -> Result<Option<&'a [u8]>> {
        self.of(name, "bytes", |v| match v {
            Value::Bytes(b) => Some(*b),
            _ => None,
        })
    }

    pub fn items(&self, name: &str) -> Result<Option<&[Value<'a>]>> {
        self.of(name, "an array", |v| match v {
            Value::Array(items) => Some(&items[..]),
            _ => None,
        })
    }

    fn of<'s, T>(
        &'s self,
        name: &str,
        what: &str,
        get: impl Fn(&'s Value<'a>) -> Option<T>,
    ) -> Result<Option<T>> {
        match self.field(name) {
            Err(_) | Ok(Value::Null) => Ok(None),
            Ok(v) => get(v)
                .map(Some)
                .with_context(|| format!("an Avro field {name} that is not {what}")),
        }
    }
}

impl Schema {
    /// (recursion: a level of the JSON, which `serde_json` reads to 128 of)
    fn of(json: &Json) -> Result<Schema> {
        let name = match json {
            Json::String(name) => name,
            Json::Array(variants) => {
                return Ok(Schema::Union(
                    variants.iter().map(Schema::of).collect::<Result<_>>()?,
                ));
            }
            Json::Object(o) => match o.get("type") {
                Some(Json::String(name)) => name,
                // (a type may be written within one)
                Some(of) => return Schema::of(of),
                None => bail!("an Avro schema with no type"),
            },
            _ => bail!("an Avro schema that is no type"),
        };
        let get = |key: &str| {
            json.get(key)
                .with_context(|| format!("an Avro {name} with no {key}"))
        };
        let list = |key: &str| {
            get(key)?
                .as_array()
                .with_context(|| format!("an Avro {name} whose {key} are no list"))
        };
        Ok(match name.as_str() {
            "null" => Schema::Null,
            "boolean" => Schema::Boolean,
            "int" => Schema::Int,
            "long" => Schema::Long,
            "float" => Schema::Fixed(4),
            "double" => Schema::Fixed(8),
            "bytes" => Schema::Bytes,
            "string" => Schema::String,
            "fixed" => Schema::Fixed(
                (get("size")?.as_u64())
                    .and_then(|n| usize::try_from(n).ok())
                    .context("an Avro fixed of no size")?,
            ),
            "enum" => Schema::Enum(list("symbols")?.len()),
            "array" => {
                let items = Schema::of(get("items")?)?;
                // (the count alone would make as many of them as it says)
                ensure!(!items.is_empty(), "an Avro array of items no bytes encode");
                Schema::Array(items.into())
            }
            "map" => Schema::Map(Schema::of(get("values")?)?.into()),
            "record" => {
                let mut fields: Vec<(String, Schema)> = vec![];
                let mut names = HashSet::new();
                for f in list("fields")? {
                    let name = f.get("name").and_then(Json::as_str);
                    let name = name.context("an Avro record's field with no name")?;
                    ensure!(names.insert(name), "an Avro record of two fields {name}");
                    let of = Schema::of(f.get("type").context("an Avro field with no type")?)?;
                    ensure!(
                        !of.is_empty(),
                        "an Avro record of a field no bytes encode, {name}"
                    );
                    fields.push((name.into(), of));
                }
                Schema::Record(fields)
            }
            name => bail!("an Avro schema that refers to {name}"),
        })
    }

    /// Whether its values take no bytes. (A record's fields each take one.)
    fn is_empty(&self) -> bool {
        match self {
            Schema::Null | Schema::Fixed(0) => true,
            Schema::Record(fields) => fields.is_empty(),
            _ => false,
        }
    }

    /// Appends `value` as this type. A union's is its first variant that may be it.
    fn put(&self, value: &Value<'_>, out: &mut Vec<u8>) -> Result<()> {
        match (self, value) {
            (Schema::Null, Value::Null) => {}
            (Schema::Boolean, Value::Bool(b)) => out.push(u8::from(*b)),
            (Schema::Int, Value::Long(n)) => {
                ensure!(i32::try_from(*n).is_ok(), "{n} is no Avro int");
                put_long(out, *n);
            }
            (Schema::Long, Value::Long(n)) => put_long(out, *n),
            (Schema::Bytes, Value::Bytes(b)) => put_sized(out, b),
            (Schema::String, Value::Text(s)) => put_sized(out, s.as_bytes()),
            (Schema::Union(variants), value) => {
                let null = |s: &Schema| (*s == Schema::Null) == (*value == Value::Null);
                let at = variants.iter().position(null);
                let at = at.context("an Avro union of no such value")?;
                put_long(out, at as i64);
                variants[at].put(value, out)?;
            }
            (Schema::Record(fields), Value::Record(values)) => {
                ensure!(
                    fields.len() == values.len(),
                    "an Avro record of {} fields, given {}",
                    fields.len(),
                    values.len()
                );
                for ((name, of), (given, value)) in fields.iter().zip(values) {
                    ensure!(name == given, "an Avro record's {name}, given {given}");
                    of.put(value, out).with_context(|| name.clone())?;
                }
            }
            (Schema::Array(of), Value::Array(items)) => {
                if !items.is_empty() {
                    put_long(out, items.len() as i64);
                    items.iter().try_for_each(|i| of.put(i, out))?;
                }
                put_long(out, 0);
            }
            (of, value) => bail!("an Avro {of:?}, given {value:?}"),
        }
        Ok(())
    }

    /// The next value of this type, None if it is not there or not one. `left` is what may
    /// still be charged; spent, it is none. (recursion: the schema's depth)
    fn read<'a>(&'a self, b: &mut Reader<'a>, left: &mut u64) -> Option<Value<'a>> {
        *left = left.saturating_sub(VALUE_BYTES);
        (*left > 0).then_some(())?;
        Some(match self {
            Schema::Null => Value::Null,
            Schema::Boolean => match b.take(1)? {
                [0] => Value::Bool(false),
                [1] => Value::Bool(true),
                _ => return None,
            },
            Schema::Int => Value::Long(b.i32()?.into()),
            Schema::Long => Value::Long(b.i64()?),
            Schema::Bytes => Value::Bytes(sized(b)?),
            Schema::String => Value::Text(std::str::from_utf8(sized(b)?).ok()?.into()),
            Schema::Fixed(n) => {
                b.take(*n)?;
                Value::Other
            }
            Schema::Enum(n) => {
                (b.size()? < *n).then_some(())?;
                Value::Other
            }
            Schema::Union(variants) => variants.get(b.size()?)?.read(b, left)?,
            Schema::Record(fields) => {
                let mut values = Vec::with_capacity(fields.len());
                for (name, of) in fields {
                    values.push((name.as_str().into(), of.read(b, left)?));
                }
                Value::Record(values)
            }
            Schema::Array(of) => {
                let mut items = vec![];
                counted(b, |b| {
                    items.push(of.read(b, left)?);
                    Some(())
                })?;
                Value::Array(items)
            }
            Schema::Map(of) => {
                counted(b, |b| {
                    sized(b)?;
                    of.read(b, left).map(drop)
                })?;
                Value::Other
            }
        })
    }
}

fn put_long(out: &mut Vec<u8>, v: i64) {
    put_varint(out, zigzag(v));
}

fn put_sized(out: &mut Vec<u8>, b: &[u8]) {
    put_long(out, b.len() as i64);
    out.extend_from_slice(b);
}

/// A length and as many bytes: no more than are there.
fn sized<'a>(b: &mut Reader<'a>) -> Option<&'a [u8]> {
    let n = b.size()?;
    b.take(n)
}

/// An array's or a map's items, each read by `item`, to the count of none.
fn counted<'a>(
    b: &mut Reader<'a>,
    mut item: impl FnMut(&mut Reader<'a>) -> Option<()>,
) -> Option<()> {
    loop {
        let n = b.i64()?;
        // (a negative count is followed by its items' length in bytes)
        if n < 0 {
            b.i64()?;
        }
        if n == 0 {
            return Some(());
        }
        // (an item takes a byte at least, so a count that lies ends with them)
        (0..n.unsigned_abs()).try_for_each(|_| item(b))?;
    }
}

/// `values` as a file of `schema`, whose header holds `meta` too. `sync`: 16 bytes no other
/// file has, that end each block.
pub fn write(
    schema: &str,
    meta: &[(&str, String)],
    sync: [u8; 16],
    values: &[Value<'_>],
) -> Result<Vec<u8>> {
    let of = Schema::of(&serde_json::from_str(schema)?)?;
    let mut out = MAGIC.to_vec();
    put_long(&mut out, meta.len() as i64 + 2);
    let own = [("avro.schema", schema), ("avro.codec", "null")];
    for (k, v) in (own.into_iter()).chain(meta.iter().map(|(k, v)| (*k, v.as_str()))) {
        put_sized(&mut out, k.as_bytes());
        put_sized(&mut out, v.as_bytes());
    }
    put_long(&mut out, 0);
    out.extend_from_slice(&sync);
    let (mut block, mut held) = (vec![], 0);
    for (i, v) in values.iter().enumerate() {
        of.put(v, &mut block)?;
        held += 1;
        if block.len() >= BLOCK || i + 1 == values.len() {
            put_long(&mut out, held);
            put_sized(&mut out, &block);
            out.extend_from_slice(&sync);
            block.clear();
            held = 0;
        }
    }
    Ok(out)
}

/// The header of a file: its schema, whether its blocks are deflated, and what ends each.
fn header<'a>(b: &mut Reader<'a>) -> Result<(Schema, bool, &'a [u8])> {
    let (mut schema, mut codec, mut entries) = (None, None, 0);
    let mut twice = false;
    counted(b, |b| {
        entries += 1;
        (entries <= HEADER_ENTRIES).then_some(())?;
        let (k, v) = (sized(b)?, sized(b)?);
        twice |= match k {
            b"avro.schema" => schema.replace(v).is_some(),
            b"avro.codec" => codec.replace(v).is_some(),
            _ => false,
        };
        Some(())
    })
    .with_context(|| match entries > HEADER_ENTRIES {
        true => format!("an Avro file of more than {HEADER_ENTRIES} header entries"),
        false => CUT.into(),
    })?;
    ensure!(!twice, "an Avro file that says its schema or codec twice");
    let deflated = match codec {
        None | Some(b"null") => false,
        Some(b"deflate") => true,
        Some(c) => bail!(
            "an Avro codec this reader has not, {}: null or deflate",
            c.escape_ascii()
        ),
    };
    let schema = schema.context("an Avro file with no schema")?;
    ensure!(
        schema.len() <= SCHEMA_BYTES,
        "an Avro file whose schema is {} bytes",
        schema.len()
    );
    let schema = serde_json::from_slice(schema).context("an Avro file's schema")?;
    let sync = b.take(16).context(CUT)?;
    Ok((Schema::of(&schema)?, deflated, sync))
}

/// The values of the Avro file `file`, in order, each given to `each` and then dropped.
pub fn read(
    file: &[u8],
    limits: Limits,
    mut each: impl FnMut(Value<'_>) -> Result<()>,
) -> Result<()> {
    let file = file.strip_prefix(MAGIC);
    let mut b = Reader::new(file.context("not an Avro object container file")?);
    let (schema, deflated, sync) = header(&mut b)?;
    let (mut room, mut left) = (limits.inflated, limits.decoded);
    while !b.rest().is_empty() {
        let values = b.i64().context(CUT)?;
        let mut block = Cow::Borrowed(sized(&mut b).context(CUT)?);
        ensure!(
            b.take(16).context(CUT)? == sync,
            "an Avro block without the file's sync marker"
        );
        if deflated {
            use miniz_oxide::inflate::{TINFLStatus, decompress_to_vec_with_limit};
            let plain = decompress_to_vec_with_limit(&block, room).map_err(|e| match e.status {
                TINFLStatus::HasMoreOutput => anyhow::anyhow!(
                    "an Avro file whose blocks inflate past the {} bytes they may",
                    limits.inflated
                ),
                status => anyhow::anyhow!("a damaged deflated Avro block: {status:?}"),
            })?;
            room -= plain.len();
            block = plain.into();
        }
        ensure!(
            usize::try_from(values).is_ok_and(|n| n <= block.len()),
            "an Avro block of {} bytes that says it holds {values} values",
            block.len()
        );
        let mut b = Reader::new(&block);
        for _ in 0..values {
            let value = schema.read(&mut b, &mut left);
            ensure!(
                left > 0,
                "a file of the table that decodes past the {} bytes it may",
                limits.decoded
            );
            each(value.context(
                "an Avro block cut short, or one whose values are not what its schema says",
            )?)?;
        }
        ensure!(
            b.rest().is_empty(),
            "an Avro block of bytes past its values"
        );
    }
    Ok(())
}

#[cfg(test)]
mod props {
    use super::*;
    use apache_avro::types::Value as Theirs;
    use apache_avro::{Codec, DeflateSettings};
    use proptest::prelude::*;

    const LIMITS: Limits = Limits {
        inflated: 100_000,
        decoded: 10_000_000,
    };

    /// A file of the header `meta` and the blocks (their value counts and bytes).
    fn file(meta: &[(&str, &[u8])], blocks: &[(i64, &[u8])]) -> Vec<u8> {
        let mut f = MAGIC.to_vec();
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

    /// `file` of a schema.
    fn of(schema: &str, blocks: &[(i64, &[u8])]) -> Vec<u8> {
        file(&[("avro.schema", schema.as_bytes())], blocks)
    }

    /// The values of `file`, as they say themselves.
    fn read_to(file: &[u8], limits: Limits) -> Result<Vec<String>> {
        let mut all = vec![];
        read(file, limits, |v| {
            all.push(format!("{v:?}"));
            Ok(())
        })?;
        Ok(all)
    }

    fn refused(file: &[u8], why: &str) {
        let e = format!("{:#}", read_to(file, LIMITS).unwrap_err());
        assert!(e.contains(why), "{e}, not {why}");
    }

    fn longs(values: impl IntoIterator<Item = i64>) -> Vec<u8> {
        let mut b = vec![];
        values.into_iter().for_each(|v| put_long(&mut b, v));
        b
    }

    /// Why: a few bytes may declare any length, and a deflated block inflate to any.
    #[test]
    fn a_file_that_declares_more_than_it_has_is_refused() {
        let own = |codec: &'static [u8]| [("avro.schema", &b"\"long\""[..]), ("avro.codec", codec)];
        let deflated = |raw: &[u8]| miniz_oxide::deflate::compress_to_vec(raw, 6);
        let raw = [0; 60_000];
        let block = deflated(&raw);
        let good = file(&own(b"deflate"), &[(60_000, &block)]);
        assert_eq!(read_to(&good, LIMITS).unwrap(), vec!["Long(0)"; 60_000]);
        // (two blocks, each within the bound, past it together; one that is all of it)
        let two = file(&own(b"deflate"), &[(60_000, &block), (60_000, &block)]);
        refused(&two, "inflate past the 100000");
        let exact = |inflated| Limits { inflated, ..LIMITS };
        assert!(read_to(&good, exact(60_000)).is_ok() && read_to(&good, exact(59_999)).is_err());
        assert!(read_to(&two, exact(120_000)).is_ok());
        refused(
            &file(&own(b"deflate"), &[(1, b"\xff\xff")]),
            "damaged deflated",
        );
        refused(&of("\"long\"", &[(2, &[0])]), "says it holds 2");
        refused(&of("\"long\"", &[(-1, &[0])]), "says it holds -1");
        refused(&of("\"long\"", &[(1, &[0, 0])]), "bytes past its values");
        refused(
            &file(&own(b"zstandard"), &[]),
            "an Avro codec this reader has not, zstandard",
        );
        let twice = [own(b"null"), own(b"null")].concat();
        refused(&file(&twice[..3], &[]), "twice");
        refused(&file(&[twice[0], twice[1], twice[3]], &[]), "twice");
        refused(b"Obj\x02", "not an Avro");
        refused(&file(&[], &[]), "no schema");
        // (a block, a key and a map of 500 MB in a file of bytes)
        let huge = 500 << 20;
        for head in [
            [of("\"long\"", &[]), longs([1, huge])].concat(),
            [MAGIC, &longs([1, huge])].concat(),
            [MAGIC, &longs([huge])].concat(),
        ] {
            refused(&head, "declares more");
        }
        let mut marker = good.clone();
        *marker.last_mut().unwrap() ^= 1;
        refused(&marker, "sync marker");
        // (cut where its header ends, it is a file of no values)
        let head = file(&own(b"deflate"), &[]).len();
        for cut in 0..good.len() {
            assert_eq!(read_to(&good[..cut], LIMITS).is_ok(), cut == head, "{cut}");
        }
        // (a map's block written with its length, its count negative)
        let mut sized_map = [MAGIC, &longs([-1, 20])].concat();
        put_sized(&mut sized_map, b"avro.schema");
        put_sized(&mut sized_map, b"\"long\"");
        sized_map.extend([0; 17]);
        assert!(read_to(&sized_map, LIMITS).unwrap().is_empty());
    }

    /// Why (independent review): a header of empty entries takes many times its bytes, and a
    /// schema's text many times its own.
    #[test]
    fn a_header_is_held_to_its_bounds() {
        let with = |n: usize| {
            let mut meta: Vec<(&str, &[u8])> = vec![("", b""); n - 1];
            meta.push(("avro.schema", b"\"long\""));
            file(&meta, &[])
        };
        assert!(read_to(&with(HEADER_ENTRIES), LIMITS).is_ok());
        refused(&with(HEADER_ENTRIES + 1), "more than 1024 header entries");
        let long = |n: usize| of(&format!("\"long\"{}", " ".repeat(n - 6)), &[]);
        assert!(read_to(&long(SCHEMA_BYTES), LIMITS).is_ok());
        refused(&long(SCHEMA_BYTES + 1), "schema is 1048577 bytes");
        refused(&of("{", &[]), "an Avro file's schema");
        // (a level a level: refused before it is one of ours)
        refused(&of(&"[".repeat(1 << 20), &[]), "an Avro file's schema");
    }

    /// Why: a value is a value whatever its bytes, so a count of ones no byte is for, or of a
    /// type that holds itself, is memory (or a stack) for the asking.
    #[test]
    fn a_schema_whose_values_have_no_bytes_or_no_end_is_refused() {
        let record =
            |fields: &str| format!(r#"{{"type":"record","name":"o","fields":[{fields}]}}"#);
        let empty = record("");
        let none = r#"{"type":"fixed","name":"f","size":0}"#;
        for of_none in ["\"null\"", none, &empty] {
            let list = format!(r#"{{"type":"array","items":{of_none}}}"#);
            refused(&of(&list, &[]), "no bytes encode");
            let field = record(&format!(r#"{{"name":"b","type":{of_none}}}"#));
            refused(&of(&field, &[]), "no bytes encode, b");
        }
        // (which a name may be of too)
        for (schema, why) in [
            (record(r#"{"name":"a","type":["null","o"]}"#), "refers to o"),
            (record(r#"{"type":"long"}"#), "with no name"),
            (record(r#"{"name":"a"}"#), "with no type"),
            // (independent review: the first of them was read, whichever its writer meant)
            (
                record(
                    r#"{"name":"a","type":"int"},{"name":"b","type":"int"},{"name":"a","type":"int"}"#,
                ),
                "two fields a",
            ),
            (
                r#"{"type":"record","name":"o"}"#.into(),
                "record with no fields",
            ),
            (
                r#"{"type":"enum","symbols":7}"#.into(),
                "symbols are no list",
            ),
            (r#"{"type":"fixed","size":-1}"#.into(), "no size"),
            (r#"{"type":"array"}"#.into(), "array with no items"),
            (r#"{"type":"map"}"#.into(), "map with no values"),
            (r#"{"name":"o"}"#.into(), "schema with no type"),
            ("7".into(), "is no type"),
        ] {
            refused(&of(&schema, &[]), why);
        }
        let huge =
            record(r#"{"name":"a","type":{"type":"fixed","name":"f","size":4611686018427387904}}"#);
        refused(&of(&huge, &[(1, b"x")]), "cut short");
        let list = r#"{"type":"array","items":["null","long"]}"#;
        refused(&of(list, &[(1, &longs([1000]))]), "cut short");
    }

    /// Why: each value is held as one, so what they take is charged as they are read, and a
    /// file ends at its bound, not past it.
    #[test]
    fn a_file_that_decodes_past_its_bound_is_refused() {
        let list = of(
            r#"{"type":"array","items":"long"}"#,
            &[(1, &longs([2, 7, 7, 0]))],
        );
        let within = |decoded| read_to(&list, Limits { decoded, ..LIMITS });
        assert!(within(3 * VALUE_BYTES + 1).is_ok());
        let e = within(3 * VALUE_BYTES).unwrap_err().to_string();
        assert!(
            e.contains(&format!("decodes past the {}", 3 * VALUE_BYTES)),
            "{e}"
        );
    }

    /// Why: a value is passed over by its schema, whatever shapes a writer's holds (floats,
    /// maps, a null branch, a count with its block's length), and read as nothing else.
    #[test]
    fn a_value_of_each_shape_is_read_or_passed_over() {
        let schema = r#"{"type":"record","name":"o","fields":[
            {"name":"f","type":"float"},{"name":"d","type":"double"},
            {"name":"m","type":{"type":"map","values":"long"}},
            {"name":"e","type":{"type":"enum","name":"x","symbols":["A","B"]}},
            {"name":"u","type":["null",{"type":"long","logicalType":"timestamp-micros"}]},
            {"name":"i","type":{"type":{"type":"int"}}},
            {"name":"t","type":"boolean"},
            {"name":"a","type":{"type":"array","items":"long"}},
            {"name":"s","type":"string"}]}"#;
        let mut b = vec![0; 12];
        put_long(&mut b, 1);
        put_sized(&mut b, b"k");
        // (the map's value and end, the enum's second, the union's null, an int, true, then two
        // items with their length)
        b.extend(longs([7, 0, 1, 0, -5]));
        b.push(1);
        b.extend(longs([-2, 2, 1, 2, 0]));
        put_sized(&mut b, "é".as_bytes());
        let mut read_ = vec![];
        read(&of(schema, &[(1, &b)]), LIMITS, |v| {
            for name in ["f", "d", "m", "e"] {
                assert_eq!(v.field(name)?, &Value::Other);
            }
            assert_eq!((v.long("u")?, v.long("i")?), (None, Some(-5)));
            assert_eq!((v.bool("t")?, v.text("s")?), (Some(true), Some("é")));
            assert_eq!(v.items("a")?, Some(&[Value::Long(1), Value::Long(2)][..]));
            assert_eq!(
                (v.text("u")?, v.items("u")?, v.bytes("u")?),
                (None, None, None)
            );
            assert_eq!((v.long("v")?, v.field("u")?), (None, &Value::Null));
            // (asked for another)
            for e in [
                v.long("s").unwrap_err(),
                v.text("i").unwrap_err(),
                v.bool("i").unwrap_err(),
                v.bytes("s").unwrap_err(),
                v.items("s").unwrap_err(),
            ] {
                assert!(e.to_string().contains("that is not"), "{e}");
            }
            let e = v.field("v").unwrap_err().to_string();
            assert!(e.contains("no field v"), "{e}");
            assert!(v.field("i")?.field("x").is_err());
            read_.push(());
            Ok(())
        })
        .unwrap();
        assert_eq!(read_.len(), 1);
        for cut in 0..b.len() {
            refused(
                &of(schema, &[(1, &b[..cut])]),
                if cut == 0 {
                    "says it holds"
                } else {
                    "cut short"
                },
            );
        }
        let one = |schema: &str, b: &[u8]| read_to(&of(schema, &[(1, b)]), LIMITS).is_ok();
        assert!(one("\"int\"", &longs([i64::from(i32::MIN)])));
        assert!(!one("\"int\"", &longs([1 << 31])) && !one("\"boolean\"", &[2]));
        assert!(!one("\"string\"", b"\x02\xff") && !one("[\"long\"]", &longs([1, 0])));
        let letter = r#"{"type":"enum","name":"x","symbols":["A","B"]}"#;
        assert!(one(letter, &longs([1])) && !one(letter, &longs([2])));
        assert!(!one(letter, &longs([-1])));
        assert!(one(r#"{"type":"fixed","name":"f","size":3}"#, b"abc"));
        // (what is given `each` may end the file)
        let two = of("\"long\"", &[(2, &[0, 0])]);
        assert!(read(&two, LIMITS, |_| bail!("enough")).is_err());
    }

    /// Why: a value that is not its schema's would be bytes a reader takes for another.
    #[test]
    fn a_value_that_is_not_its_schema_s_is_not_written() {
        let schema = r#"{"type":"record","name":"o","fields":[
            {"name":"i","type":"int"},{"name":"u","type":["null","long"]}]}"#;
        let put = |v: Value<'_>| write(schema, &[], [7; 16], &[v]).map_err(|e| format!("{e:#}"));
        let row = |a, i, b, u| Value::record(vec![(a, i), (b, u)]);
        put(row("i", Value::Long(1), "u", Value::Null)).unwrap();
        for (v, why) in [
            (
                row("i", Value::Long(1 << 31), "u", Value::Null),
                "i: 2147483648 is no Avro int",
            ),
            (
                row("i", Value::Bool(true), "u", Value::Null),
                "i: an Avro Int, given Bool",
            ),
            (
                row("i", Value::Long(1), "u", Value::Other),
                "u: an Avro Long, given Other",
            ),
            (
                row("u", Value::Null, "i", Value::Long(1)),
                "record's i, given u",
            ),
            (
                Value::record(vec![("i", Value::Long(1))]),
                "of 2 fields, given 1",
            ),
            (Value::Null, "given Null"),
        ] {
            let e = put(v).unwrap_err();
            assert!(e.contains(why), "{e}, not {why}");
        }
        let e = write("[\"long\"]", &[], [7; 16], &[Value::Null]).unwrap_err();
        assert!(e.to_string().contains("union of no such value"), "{e}");
    }

    /// Why: a manifest of many entries is read a block at a time by its readers.
    #[test]
    fn a_block_ends_with_the_value_that_fills_it() {
        let text = "a".repeat(BLOCK / 2 - 3);
        let values = vec![Value::Text(text.as_str().into()); 5];
        let file = write("\"string\"", &[("k", "v".into())], [7; 16], &values).unwrap();
        // (its length takes three bytes: two fill a block to the byte)
        let ends = file.windows(16).filter(|w| *w == [7; 16]).count();
        assert_eq!(ends, 1 + 3);
        let mut n = 0;
        read(&file, LIMITS, |v| {
            n += usize::from(v == values[0]);
            Ok(())
        })
        .unwrap();
        assert_eq!(n, 5);
        assert_eq!(theirs(&file).len(), 5);
    }

    /// A type of ours, by a tree: its schema, and values of it.
    #[derive(Clone, Debug)]
    enum Shape {
        Leaf(&'static str),
        Optional(Box<Shape>),
        List(Box<Shape>),
        Record(Vec<Shape>),
    }

    fn shape() -> impl Strategy<Value = Shape> {
        let leaf = prop::sample::select(vec!["boolean", "int", "long", "bytes", "string"]);
        leaf.prop_map(Shape::Leaf).prop_recursive(3, 12, 4, |of| {
            prop_oneof![
                of.clone().prop_map(|s| match s {
                    Shape::Optional(_) => s,
                    s => Shape::Optional(s.into()),
                }),
                of.clone().prop_map(|s| Shape::List(s.into())),
                prop::collection::vec(of, 1..4).prop_map(Shape::Record),
            ]
        })
    }

    /// The schema of `s`, its records named by `n`.
    fn json(s: &Shape, n: &mut usize) -> Json {
        match s {
            Shape::Leaf(name) => (*name).into(),
            Shape::Optional(of) => serde_json::json!(["null", json(of, n)]),
            Shape::List(of) => serde_json::json!({"type": "array", "items": json(of, n)}),
            Shape::Record(of) => {
                *n += 1;
                let name = format!("r{n}");
                let fields: Vec<Json> = (of.iter().enumerate())
                    .map(|(i, s)| serde_json::json!({"name": format!("f{i}"), "type": json(s, n)}))
                    .collect();
                serde_json::json!({"type": "record", "name": name, "fields": fields})
            }
        }
    }

    /// A value of `s` as this crate has it and as `apache-avro` does.
    fn value(s: &Shape) -> BoxedStrategy<(Value<'static>, Theirs)> {
        match s {
            Shape::Leaf("boolean") => (any::<bool>())
                .prop_map(|b| (Value::Bool(b), Theirs::Boolean(b)))
                .boxed(),
            Shape::Leaf("int") => (any::<i32>())
                .prop_map(|n| (Value::Long(n.into()), Theirs::Int(n)))
                .boxed(),
            Shape::Leaf("long") => (any::<i64>())
                .prop_map(|n| (Value::Long(n), Theirs::Long(n)))
                .boxed(),
            Shape::Leaf("bytes") => prop::sample::select(vec![&b""[..], b"\0", b"\xff\x01abc"])
                .prop_map(|b| (Value::Bytes(b), Theirs::Bytes(b.into())))
                .boxed(),
            Shape::Leaf(_) => ".{0,70}"
                .prop_map(|s| (Value::Text(s.clone().into()), Theirs::String(s)))
                .boxed(),
            Shape::Optional(of) => (any::<bool>(), value(of))
                .prop_map(|(null, (a, b))| match null {
                    true => (Value::Null, Theirs::Union(0, Theirs::Null.into())),
                    false => (a, Theirs::Union(1, b.into())),
                })
                .boxed(),
            Shape::List(of) => prop::collection::vec(value(of), 0..4)
                .prop_map(|items| {
                    let (a, b) = items.into_iter().unzip();
                    (Value::Array(a), Theirs::Array(b))
                })
                .boxed(),
            Shape::Record(of) => (of.iter().map(value).collect::<Vec<_>>())
                .prop_map(|fields| {
                    let named = fields.into_iter().enumerate();
                    let (a, b) = named
                        .map(|(i, (a, b))| ((format!("f{i}").into(), a), (format!("f{i}"), b)))
                        .unzip();
                    (Value::Record(a), Theirs::Record(b))
                })
                .boxed(),
        }
    }

    /// What `apache-avro` reads of `file`.
    fn theirs(file: &[u8]) -> Vec<Theirs> {
        let r = apache_avro::Reader::new(file).unwrap();
        r.map(Result::unwrap).collect()
    }

    fn table() -> impl Strategy<Value = (String, Vec<(Value<'static>, Theirs)>)> {
        shape().prop_flat_map(|s| {
            let schema = json(&s, &mut 0).to_string();
            (Just(schema), prop::collection::vec(value(&s), 0..5))
        })
    }

    proptest! {
           /// Why: other engines read a manifest by the schema in it, and theirs may be the file
           /// this node appends to: what this crate writes, the reference reads, and the other way
           /// round, stored and deflated. No damage of either panics.
           #[test]
           fn what_is_written_the_library_reads_and_the_other_way_round(
               (schema, values) in table(),
               at in any::<prop::sample::Index>(),
               bit in 0u8..8,
           ) {
               let (a, b): (Vec<_>, Vec<_>) = values.into_iter().unzip();
               let own = write(&schema, &[("k", "v".into())], [7; 16], &a).unwrap();
               prop_assert_eq!(&theirs(&own), &b);
               let r = apache_avro::Reader::new(&own[..]).unwrap();
               prop_assert_eq!(r.user_metadata().get("k").map(|v| &v[..]), Some(&b"v"[..]));
               let parsed = apache_avro::Schema::parse_str(&schema).unwrap();
               let mut files = vec![own];
               for codec in [Codec::Null, Codec::Deflate(DeflateSettings::default())] {
                   let mut w = apache_avro::Writer::with_codec(&parsed, vec![], codec).unwrap();
                   for v in &b {
    w.append_value_ref(v).unwrap();
    }
                   files.push(w.into_inner().unwrap());
               }
               let want: Vec<_> = a.iter().map(|v| format!("{v:?}")).collect();
               for file in files {
                   prop_assert_eq!(&read_to(&file, LIMITS).unwrap(), &want);
                   let at = at.index(file.len());
                   let _ = read_to(&file[..at], LIMITS);
                   let mut bad = file;
                   bad[at] ^= 1 << bit;
                   let _ = read_to(&bad, LIMITS);
               }
           }
       }
}

#[cfg(kani)]
mod proofs {
    use super::*;

    /// A length and its bytes, of any 12: no panic, and what is taken was there.
    #[kani::proof]
    #[kani::unwind(13)]
    fn any_length_takes_no_more_than_is_there() {
        let b: [u8; 12] = kani::any();
        let len: usize = kani::any();
        kani::assume(len <= b.len());
        let mut r = Reader::new(&b[..len]);
        if let Some(x) = sized(&mut r) {
            assert!(x.len() + r.rest().len() < len);
        }
    }

    /// Any counts of items of a byte each: no panic, no item more than there are bytes, and an
    /// end that was said.
    #[kani::proof]
    #[kani::unwind(6)]
    fn any_count_is_of_items_that_are_there() {
        let b: [u8; 4] = kani::any();
        let mut items = 0;
        let mut r = Reader::new(&b);
        let read = counted(&mut r, |r| {
            r.take(1)?;
            items += 1;
            Some(())
        });
        assert!(items < b.len());
        if read.is_some() {
            assert!(items + 1 + r.rest().len() <= b.len());
        }
    }
}
