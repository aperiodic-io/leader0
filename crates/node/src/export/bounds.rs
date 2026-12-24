//! What a file of the table may make the export allocate. A file comes from a store others can
//! write, so no size it declares is taken before it is held against the file and a bound:
//!
//!   Avro     `avro_plain`: every declared length within the file, deflate blocks inflated to
//!            `INFLATED_BYTES` in all; `apache-avro` then reads stored blocks alone
//!   Parquet  `leader0_tables::reader`, which holds every page's sizes and counts to `PAGE_BOUND`
//!            and a file's decoded total to `decoded_bound` as it reads

use anyhow::{Context, Result, bail, ensure};
use apache_avro::Schema;
use leader0_tables::reader::{NAME_BYTES, VALUE_BYTES};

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
/// The most entries an Avro header's metadata may have (Iceberg's have under ten): each takes
/// 16 times what the shortest takes of the file.
const AVRO_HEADER_ENTRIES: usize = 1024;
/// What an event is counted besides its values.
const ROW_BYTES: u64 = 128;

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
}

/// What a file this node writes holds of events at most, a commit's and a compaction's: half
/// what a file may decode to, so it is read back.
pub(super) const MERGE_BYTES: u64 = FILE_BYTES / 2;
/// What one Parquet page may inflate to: as much as a file this node writes holds of events. An
/// event a build's kind decodes may be `MAX_EVENT_BYTES` (256 MiB), past `INFLATED_BYTES`, and
/// is then a file of its own (`split`), its page within this.
pub(super) const PAGE_BOUND: usize = MERGE_BYTES as usize;

/// What each value of the column named `name` is charged past its bytes, at least what the
/// reader charges a long name.
fn name_bytes(name: &str) -> u64 {
    // (a list's or a map's leaf path is the name and at most 20 bytes more)
    (name.len() + 20).saturating_sub(NAME_BYTES) as u64
}

/// What a row is counted in the file it is written to: at least half of what reading it there
/// is charged, so a file of `MERGE_BYTES` of them reads back (`FILE_BYTES`).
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
        4 * VALUE_BYTES,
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

// ---- Avro object container files ----

/// A `long` as Avro writes it (a zigzag varint), taken from `b`.
fn long(b: &mut &[u8]) -> Option<i64> {
    let mut v = 0u64;
    for shift in (0..64).step_by(7) {
        let (&byte, rest) = b.split_first()?;
        *b = rest;
        v |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some((v >> 1) as i64 ^ -((v & 1) as i64));
        }
    }
    None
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
        Column, Kind, Limits, Row, Source, Val, live_files, live_files_iceberg, rows_of,
        rows_within, scan, scan_iceberg, un_uri, write_rows,
    };
    use super::*;
    use crate::node::{LocalNode, NodeConfig, StreamConfig};
    use crate::proto::{Batch, LogId};
    use apache_avro::{Codec, DeflateSettings, Schema, Writer};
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
        Ok(rows_within(file, None, Limits { page, decoded })?.len())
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
        // (a list repeating one long string: a row of it alone)
        let long = "x".repeat(10_000);
        let one = row(
            vec![],
            vec![Some(Val::List(vec![long; 1000])), None, None, None],
        );
        let file = write_rows(std::slice::from_ref(&one), &cols, 1).unwrap();
        assert!(file.len() < 4_000, "{}", file.len());
        assert_eq!(within(&file, 1 << 20, 20 << 20).unwrap(), 1);
        let err = within(&file, 1 << 20, 5 << 20).unwrap_err();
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

    /// Why: an error says which file, or an operator of a table of thousands finds it by hand.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_refused_file_is_named() {
        let (node, _data, table, url) = node("delta", 2).await;
        append(&node, 0).await;
        let paths = live_files(&url).await.unwrap();
        let name = paths[0].rsplit_once('/').unwrap().1.to_string();
        let file = table.path().join(un_uri(&paths[0]).unwrap());
        std::fs::write(file, b"PAR1 and no more").unwrap();
        let err = format!("{:#}", scan(&url).await.unwrap_err());
        assert!(err.contains(&name) && err.contains("cut one"), "{err}");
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
            row(vec![], vec![None, None, None, Some(Val::Long(1))]),
        ];
        let file = write_rows(&rows, &columns(), 1).unwrap();
        reads_back(&file, &rows, &columns());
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

    /// Why (independent review): what a compaction counts must cover a list's
    /// values, or a list of short strings merges into a file that is then refused.
    #[test]
    fn a_merge_counts_a_long_list_as_reading_does() {
        let list = Some(Val::List(vec![String::new(); 100_000]));
        let rows = vec![row(vec![], vec![list, None, None, None]); 3];
        let file = write_rows(&rows, &columns(), 1).unwrap();
        reads_back(&file, &rows, &columns());
    }

    /// (a file holds half of what it may decode to, `MERGE_BYTES`; a few bytes a column aside,
    /// its pages')
    fn reads_back(file: &[u8], rows: &[Row], columns: &[Column]) {
        let decoded = 2 * events_bytes(rows, columns) + 4096;
        assert_eq!(within(file, PAGE_BOUND, decoded).unwrap(), rows.len());
    }

    fn val(kind: Kind) -> BoxedStrategy<Option<Val>> {
        let text = || prop_oneof![3 => "[a-c]{0,2}", 1 => ".{0,60}"];
        let value = match kind {
            Kind::List => prop::collection::vec(text(), 0..20)
                .prop_map(Val::List)
                .boxed(),
            Kind::Map => prop::collection::vec((text(), prop::option::of(text())), 0..20)
                .prop_map(Val::Map)
                .boxed(),
            Kind::Long => (0..9i64).prop_map(Val::Long).boxed(),
            _ => text().prop_map(Val::Str).boxed(),
        };
        prop::option::of(value).boxed()
    }

    proptest! {
        /// Why: a commit and a compaction fill a file by what its events are counted, and the
        /// node must read back what it wrote, whatever they are.
        #[test]
        fn what_events_are_counted_covers_what_reading_them_is_charged(
            of in prop::collection::vec(
                (val(Kind::List), val(Kind::Map), val(Kind::String), val(Kind::Long), 0..99usize),
                1..60,
            ),
        ) {
            let rows: Vec<Row> = of
                .into_iter()
                .map(|(l, m, s, n, len)| row(vec![7; len], vec![l, m, s, n]))
                .collect();
            let file = write_rows(&rows, &columns(), 1).unwrap();
            reads_back(&file, &rows, &columns());
        }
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

    /// Why: what a compaction counts is what keeps a file readable: each term, to the byte.
    #[test]
    fn what_events_are_counted_is_exact() {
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
        let file = write_rows(&rows, &cols, 1).unwrap();
        let held = 100 * std::mem::size_of::<Option<Val>>() as u64;
        assert!(within(&file, 1 << 20, held).is_err());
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
        let file = write_rows(&rows, &cols, 1).unwrap();
        reads_back(&file, &rows, &cols);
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
}
