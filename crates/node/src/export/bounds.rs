//! What a file of the table may make the export allocate. A file comes from a store others can
//! write, so no size it declares is taken before it is held against the file and a bound:
//!
//!   Avro     `leader0_tables::avro`, which inflates a file's deflated blocks to
//!            `INFLATED_BYTES` in all and its values to `FILE_BYTES`
//!   Parquet  `leader0_tables::reader`, which holds every page's sizes and counts to `PAGE_BOUND`
//!            and a file's decoded total to `decoded_bound` as it reads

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
/// What an event is counted besides its values.
const ROW_BYTES: u64 = 128;

/// What a file of `len` bytes may decode to.
pub(super) fn decoded_bound(len: usize) -> u64 {
    let scaled = (len as u64).saturating_mul(FILE_RATIO);
    scaled.clamp(FILE_BYTES, FILE_CEILING)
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

#[cfg(test)]
mod props {
    use super::super::iceberg::{
        ManifestFileAvro, read_manifest_list_bytes, write_manifest_list_bytes,
    };
    use super::super::{
        Column, Kind, Limits, Row, Source, Val, live_files, live_files_iceberg, rows_of,
        rows_within, scan, scan_iceberg, un_uri, write_rows,
    };
    use super::*;
    use crate::node::{LocalNode, NodeConfig, StreamConfig};
    use crate::proto::{Batch, LogId};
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

    /// Why: a deflated block of a few hundred kilobytes inflates to whatever its reader takes,
    /// and a file's blocks to their sum.
    #[test]
    fn a_manifest_list_that_inflates_past_its_bound_is_refused() {
        use apache_avro::{Codec, DeflateSettings, Reader, Writer};
        let stored = write_manifest_list_bytes(1, None, 1, &[entry("a".repeat(1 << 20))]).unwrap();
        let mut r = Reader::new(&stored[..]).unwrap();
        let schema = r.writer_schema().clone();
        let one = r.next().unwrap().unwrap();
        let codec = Codec::Deflate(DeflateSettings::default());
        let of = |n: usize| {
            let mut w = Writer::with_codec(&schema, vec![], codec).unwrap();
            for _ in 0..n {
                w.append_value_ref(&one).unwrap();
            }
            w.into_inner().unwrap()
        };
        assert_eq!(read_manifest_list_bytes(&of(100)).unwrap().len(), 100);
        let file = of(200);
        assert!(file.len() < 1 << 20, "{}", file.len());
        let err = read_manifest_list_bytes(&file).unwrap_err();
        assert!(format!("{err:#}").contains("inflate past"), "{err:#}");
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
