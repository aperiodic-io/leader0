//! Bounds checks of the export's Parquet and Avro readers, ported from
//! `crates/node/src/export_tests/props_bounds.rs` to the cell.
//!
//! All 39: the 29 that need no node call `leader0_export::export`'s `bounds`, writer and readers
//! directly; the other ten drive a cell's node through `Rig`, which makes a pass on demand
//! (`Exporter::pass`, as `props_ext` makes it) with the node's asks run by the test's thread.
//! `a_shared_node_says_what_the_node_says` is `Arc<H>`'s `Host` forwarding, tested on the
//! cell's host.

use super::*;
use apache_avro::{Codec, DeflateSettings, Schema, Writer};
use bytes::Bytes;
use leader0_export::export::Kind as ExportColumnKind;
use leader0_export::export::bounds::*;
use leader0_export::export::iceberg::{
    MANIFEST_LIST_SCHEMA, ManifestFileAvro, read_manifest_list_bytes,
};
use leader0_export::export::{
    Column, ExportConfig, Exporter, Host, Limits, Row, Source, Val, live_files, live_files_iceberg,
    parquet_rows_within, rows_of, scan, scan_iceberg, un_uri, write_rows,
};
use parquet::file::reader::{FileReader, SerializedFileReader};
use proptest::prelude::*;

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
    let schema = Schema::parse_str(MANIFEST_LIST_SCHEMA).unwrap();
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
        ("l", ExportColumnKind::List),
        ("m", ExportColumnKind::Map),
        ("s", ExportColumnKind::String),
        ("n", ExportColumnKind::Long),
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
    let big = vec![7; 4 * MAX_BATCH_BYTES - 1024];
    let list = Some(Val::List(vec![String::new(); 1 << 20]));
    let rows = vec![
        row(big.clone(), vec![list, None, None, None]),
        row(big, vec![None, None, None, None]),
    ];
    let file = write_rows(&rows, &columns(), 1).unwrap();
    assert_eq!(rows_of(file.into()).unwrap(), rows);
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
        kind: ExportColumnKind::List,
    }];
    let list = Some(Val::List(vec![String::new(); 1000]));
    let file = write_rows(&[row(vec![], vec![list])], &cols, 1).unwrap();
    let err = within(&file, 1 << 20, 20 << 20).unwrap_err();
    assert!(format!("{err:#}").contains("decodes past"), "{err:#}");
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
            kind: ExportColumnKind::Long,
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
        kind: ExportColumnKind::Map,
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

/// Why: a long name is charged once a row and once each value the reader builds with it.
#[test]
fn a_long_name_is_charged_the_row_and_each_value() {
    let cols: Vec<Column> = (0..4)
        .map(|i| Column {
            name: format!("{i}{}", "n".repeat(99)),
            from: Source::Json("/n".into()),
            kind: ExportColumnKind::List,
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

// ---- a node's passes ----

/// A cell's node with one exported stream `s`, its table of `format` in a directory of its
/// own, and an exporter whose passes are made on demand: the host's asks are run by this
/// thread (the node is its loop's), the pass by another.
struct Rig<H> {
    _dir: tempfile::TempDir,
    table: tempfile::TempDir,
    url: String,
    n: Node,
    to: To,
    x: Exporter,
    host: H,
    asks: std::sync::mpsc::Receiver<crate::export::Ask>,
    rt: tokio::runtime::Runtime,
    format: String,
}

impl Rig<()> {
    fn new(format: &str, compact_files: usize) -> Rig<impl Host> {
        Rig::with(
            format,
            serde_json::json!({ "compact_files": compact_files }),
        )
    }

    /// `extra`'s fields added to the export's config.
    fn with(format: &str, extra: serde_json::Value) -> Rig<impl Host> {
        let table = tempfile::tempdir().unwrap();
        let url = format!("file://{}", table.path().display());
        let mut x = serde_json::json!({
            "url": url, "format": format, "max_delay_ms": 0, "interval_ms": 60_000,
        });
        x.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        let export: ExportConfig = serde_json::from_value(x).unwrap();
        let class = StreamConfig {
            export: true,
            ..Default::default()
        };
        let (dir, n, to, _) = lone(|c| {
            c.export = Some(export.clone());
            c.streams = [("s".into(), class.clone())].into();
        });
        let db = leader0_export::summary::Db::open(&dir.path().join("a.redb"), 1 << 20).unwrap();
        let (tx, asks) = std::sync::mpsc::channel::<crate::export::Ask>();
        let tx = parking_lot::Mutex::new(tx);
        let host = crate::export::host(
            n.cfg.clone(),
            db,
            Box::new(move |f| tx.lock().send(f).is_ok()),
        );
        Rig {
            x: Exporter::open(&export).unwrap(),
            host,
            _dir: dir,
            table,
            url,
            n,
            to,
            asks,
            rt: tokio::runtime::Runtime::new().unwrap(),
            format: format.into(),
        }
    }
}

impl<H: Host> Rig<H> {
    /// Runs `f` on another thread while this one serves the node's asks.
    fn serve<T: Send>(
        &mut self,
        f: impl FnOnce(&tokio::runtime::Runtime, &Exporter, &H) -> T + Send,
    ) -> T {
        let (rt, x, host, n, asks) = (&self.rt, &self.x, &self.host, &self.n, &self.asks);
        std::thread::scope(|s| {
            let made = s.spawn(|| f(rt, x, host));
            while !made.is_finished() {
                if let Ok(a) = asks.recv_timeout(Duration::from_millis(5)) {
                    a(n);
                }
            }
            made.join().unwrap()
        })
    }

    fn pass(&mut self) {
        self.serve(|rt, x, host| {
            rt.block_on(x.pass(host, leader0_wire::cursor::now_ms()))
                .unwrap()
        });
    }

    /// One batch of the stream `s` at `seq`, of an event of `payload`, exported at once.
    fn append_of(&mut self, seq: u64, payload: &[u8]) {
        let b = Batch::encode(&log("s", "w", 1), seq, &[(seq + 1, payload)]).unwrap();
        self.put(&b, seq, 1);
        self.pass();
    }

    fn put(&mut self, b: &Bytes, seq: u64, count: u64) {
        self.to.put(Kind::Append, &encode_append(1, b)).unwrap();
        let end = seq + count - 1;
        let n = &mut self.n;
        until("it is applied", || {
            n.turn().unwrap();
            n.core
                .table
                .get("s")
                .is_some_and(|s| s.logs.iter().any(|l| l.next > end))
        });
    }

    fn append(&mut self, seq: u64) {
        self.append_of(seq, b"x");
    }

    /// The table's live files.
    fn live(&self) -> Vec<String> {
        match self.format.as_str() {
            "delta" => self.rt.block_on(live_files(&self.url)).unwrap(),
            _ => self.rt.block_on(live_files_iceberg(&self.url)).unwrap(),
        }
    }

    /// The first live file's path in the table's directory.
    fn first(&self) -> std::path::PathBuf {
        let f = self.live().remove(0);
        let f = if self.format == "delta" {
            un_uri(&f).unwrap()
        } else {
            f
        };
        self.table.path().join(f)
    }

    fn rows(&self) -> usize {
        match self.format.as_str() {
            "delta" => self.rt.block_on(scan(&self.url)).unwrap().len(),
            _ => self.rt.block_on(scan_iceberg(&self.url)).unwrap().len(),
        }
    }
}

/// Why: the compactor beside the nodes has its host behind an `Arc`: what it is told of the
/// node's logs, batches, holes and times is what the host itself says.
#[test]
fn a_shared_node_says_what_the_node_says() {
    let mut r = Rig::new("delta", 2);
    r.append(0);
    r.append(1);
    let l = log("s", "w", 1);
    let both = std::sync::Arc::new(r.host);
    let (one, both) = (&*both, &both);
    let (n, asks) = (&r.n, &r.asks);
    std::thread::scope(|s| {
        let made = s.spawn(|| {
            assert_eq!(Host::compacts(both, "s"), Host::compacts(one, "s"));
            let of = |f: Vec<leader0_wire::proto::Frontier>| {
                f.into_iter().map(|f| f.log).collect::<Vec<_>>()
            };
            let logs = of(Host::logs_of(both, "s").unwrap());
            assert_eq!(logs, of(Host::logs_of(one, "s").unwrap()));
            assert_eq!(logs, std::slice::from_ref(&l));
            let got = Host::batches(both, &l, 0, 1 << 20).unwrap();
            assert_eq!(got.len(), 2);
            assert_eq!(got, Host::batches(one, &l, 0, 1 << 20).unwrap());
            assert_eq!(Host::past_gone(both, &l, 0), Host::past_gone(one, &l, 0));
            let at = Host::cursor_at(both, "s", 0).unwrap();
            assert_eq!(at, Host::cursor_at(one, "s", 0).unwrap());
        });
        while !made.is_finished() {
            if let Ok(a) = asks.recv_timeout(Duration::from_millis(5)) {
                a(n);
            }
        }
        made.join().unwrap();
    });
}

/// Why: an error says which file, or an operator of a table of thousands finds it by hand.
#[test]
fn a_refused_file_is_named() {
    let mut r = Rig::new("delta", 2);
    r.append(0);
    let file = r.first();
    let name = file.file_name().unwrap().to_str().unwrap().to_string();
    let body = zstd_frame(b"\x01\0\0\0x");
    let pages = with(page(0, i64::from(i32::MAX), body.len() as i64, 1), &body);
    std::fs::write(file, parquet(&pages, 1, false)).unwrap();
    let err = format!("{:#}", r.rt.block_on(scan(&r.url)).unwrap_err());
    assert!(err.contains(&name) && err.contains("past"), "{err}");
}

/// Why: a compaction holds its files' events and writes them as one, which the node must
/// read back: files past what one may hold are left as they are.
#[test]
fn a_compaction_takes_no_more_than_a_file_may_hold() {
    for format in ["delta", "iceberg"] {
        let mut r = Rig::new(format, 3);
        let one = events_bytes(&[row(b"x".to_vec(), vec![])], &[]);
        r.x.merge_bytes.store(2 * one + 100, Relaxed);
        for seq in 0..3 {
            r.append(seq);
        }
        assert_eq!(r.live().len(), 2, "{format}: two of three merged");
        assert_eq!(r.rows(), 3, "{format}");
    }
}

/// Why (independent review): a commit had no bound, so `target_file_bytes` of gigabytes
/// wrote a file the node then refused.
#[test]
fn a_commit_writes_no_file_past_what_one_may_hold() {
    for format in ["delta", "iceberg"] {
        let mut r = Rig::new(format, 100);
        r.x.merge_bytes.store(1000, Relaxed);
        let events: Vec<(u64, &[u8])> = (1..=10).map(|i| (i, &b"x"[..])).collect();
        let b = Batch::encode(&log("s", "w", 1), 0, &events).unwrap();
        r.put(&b, 0, 10);
        r.pass();
        let files = r.live().len();
        assert!(files > 1, "{format}: {files}");
        assert_eq!(r.rows(), 10, "{format}");
    }
}

/// Why (independent review): a file a compaction could not read failed every pass after
/// it, so nothing more was exported.
#[test]
fn a_file_a_compaction_cannot_read_is_set_aside() {
    // (of two files, one unreadable: nothing to merge it with)
    for (format, compact) in [("delta", 3), ("iceberg", 3), ("delta", 2), ("iceberg", 2)] {
        let mut r = Rig::new(format, compact);
        r.append(0);
        std::fs::write(r.first(), b"junk").unwrap();
        for seq in 1..5 {
            r.append(seq);
        }
        let files = r.live().len();
        assert!(files < 5, "{format}: the others merge: {files}");
        // (not counted to `compact_files` once set aside: of three, a merge every other file)
        let merges = r.x.stats.compactions.load(Relaxed);
        assert_eq!(merges, if compact == 3 { 2 } else { 3 }, "{format}");
    }
}

/// Why (independent review): files too big to merge, smallest by their compressed size,
/// were picked first at every pass, and nothing in their partition was ever merged.
#[test]
fn files_too_big_to_merge_leave_the_others_to() {
    for format in ["delta", "iceberg"] {
        let mut r = Rig::new(format, 4);
        r.x.merge_bytes.store(50_000, Relaxed);
        let noise: Vec<u8> = (0..3000u32).map(|_| rand::random()).collect();
        let zeros = vec![0; 40_000];
        for (seq, payload) in [&zeros, &zeros, &noise, &noise].into_iter().enumerate() {
            r.append_of(seq as u64, payload);
        }
        for _ in 0..3 {
            r.pass();
        }
        assert_eq!(r.live().len(), 3, "{format}: the two small ones merged");
    }
}

/// Why: files merge up to exactly what a compaction takes, and any number of them.
#[test]
fn a_compaction_merges_up_to_its_bound_exactly() {
    for format in ["delta", "iceberg"] {
        let mut r = Rig::new(format, 3);
        r.append(0);
        let bytes = std::fs::read(r.first()).unwrap();
        let one = events_bytes(&rows_of(bytes.into()).unwrap(), &[]);
        // (three files of one event each: the bound holds exactly all three)
        r.x.merge_bytes.store(3 * one, Relaxed);
        r.append(1);
        r.append(2);
        assert_eq!(r.live().len(), 1, "{format}");
        assert_eq!(r.rows(), 3, "{format}");
    }
}

/// Why (independent review): a row of very many small values can be charged more than any
/// file may decode to, and its file could then not be read: it is left out, counted.
#[test]
fn a_row_no_file_may_hold_is_left_out_and_counted() {
    for format in ["delta", "iceberg"] {
        let mut r = Rig::new(format, 100);
        r.x.row_bytes.store(2000, Relaxed);
        r.append_of(0, &[b'x'; 4000]);
        r.append(1);
        assert_eq!(r.rows(), 1, "{format}");
        assert_eq!(r.x.stats.skipped.load(Relaxed), 1, "{format}");
    }
}

/// Why (independent review): a row left out opens no partition, so it takes no other
/// partition's place under `max_open_partitions`.
#[test]
fn a_row_left_out_takes_no_partition_s_place() {
    let mut r = Rig::with("delta", serde_json::json!({ "max_open_partitions": 1 }));
    r.x.row_bytes.store(2000, Relaxed);
    // (two days of event time: the first's row left out, the second's in its own)
    let day = 86_400_000_000;
    let big = [b'x'; 4000];
    let b = Batch::encode(&log("s", "w", 1), 0, &[(1, &big[..]), (2 * day, b"x")]).unwrap();
    r.put(&b, 0, 2);
    r.pass();
    let files = r.live();
    assert!(files[0].contains("dt=1970-01-03"), "{files:?}");
}

/// Why: a row charged exactly what one may be is written.
#[test]
fn a_row_at_its_bound_is_written() {
    let mut r = Rig::new("delta", 100);
    r.append(0);
    let bytes = std::fs::read(r.first()).unwrap();
    let one = events_bytes(&rows_of(bytes.into()).unwrap(), &[]);
    r.x.row_bytes.store(one, Relaxed);
    r.append(1);
    assert_eq!(r.rows(), 2);
    assert_eq!(r.x.stats.skipped.load(Relaxed), 0);
}
