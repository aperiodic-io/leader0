//! What this crate writes, held against the `parquet` crate: it reads the rows that were
//! written, and says of each column what it says of its own file of the same rows
//! (`props_reader`: what this crate reads, of both's).
//! `files_for_the_engines` writes files for `crates/tables/engines.py`: four other readers.

mod props_reader;
mod shapes;

mod props {
    use crate::shapes::{Datum, Row, library, ours, read};
    use bytes::Bytes;
    use leader0_tables::schema::{Field, Kind, Schema};
    use leader0_tables::writer::{Cell, Options, PAGE_BYTES, Writer};
    use parquet::basic::{Compression, Encoding, PageType};
    use parquet::file::metadata::{
        ColumnChunkMetaData, PageEncodingStats, ParquetMetaDataOptions, ParquetMetaDataReader,
    };
    use parquet::file::properties::ReaderProperties;
    use parquet::file::reader::{FileReader, SerializedFileReader};
    use parquet::file::serialized_reader::ReadOptionsBuilder;
    use proptest::prelude::*;

    const O: Options = Options {
        zstd: Some(1),
        page: PAGE_BYTES,
        dictionary: true,
        bloom: false,
    };

    /// Text that repeats, that is long, and that ends in the characters a bound cannot count up.
    fn text() -> impl Strategy<Value = String> {
        prop_oneof![
            4 => "[a-c]{0,2}",
            1 => ".{0,40}",
            1 => ("[a-zé€😀]{55,70}", 0..4usize).prop_map(|(s, n)| s + &"\u{10ffff}".repeat(n)),
            1 => (0..70usize).prop_map(|n| "\u{10ffff}".repeat(n)),
        ]
    }

    fn kind() -> impl Strategy<Value = Kind> {
        let scalar = prop_oneof![
            Just(Kind::Bool),
            Just(Kind::Int),
            Just(Kind::Long),
            Just(Kind::Double),
            Just(Kind::Bytes),
            Just(Kind::Text),
            Just(Kind::Map),
            any::<bool>().prop_map(|nulls| Kind::List { nulls }),
        ];
        scalar.prop_recursive(2, 8, 4, |kind| {
            prop::collection::vec((kind, any::<bool>()), 1..4)
                .prop_map(|members| Kind::Group(fields_of(members)))
        })
    }

    fn fields_of(kinds: Vec<(Kind, bool)>) -> Vec<Field> {
        (kinds.into_iter().enumerate())
            .map(|(i, (kind, optional))| Field {
                optional,
                ..Field::required(&format!("f{i}"), kind)
            })
            .collect()
    }

    fn datum(f: &Field) -> BoxedStrategy<Datum> {
        let item = |nulls: bool| {
            let null = if nulls { 1 } else { 0 };
            prop_oneof![3 => text().prop_map(Some), null => Just(None)]
        };
        let value = match &f.kind {
            Kind::Bool => any::<bool>().prop_map(Datum::Bool).boxed(),
            Kind::Int => prop_oneof![any::<i32>(), -2..2i32]
                .prop_map(Datum::Int)
                .boxed(),
            Kind::Long => prop_oneof![any::<i64>(), -2..2i64]
                .prop_map(Datum::Long)
                .boxed(),
            Kind::Double => prop_oneof![
                any::<f64>(),
                prop::sample::select(vec![0.0, -0.0, f64::NAN, 1.5, f64::INFINITY]),
            ]
            .prop_map(|v| Datum::Double(v.to_bits()))
            .boxed(),
            Kind::Bytes => prop_oneof![
                prop::collection::vec(any::<u8>(), 0..80),
                (0..70usize).prop_map(|n| vec![0xff; n]),
            ]
            .prop_map(Datum::Bytes)
            .boxed(),
            Kind::Text => text().prop_map(Datum::Text).boxed(),
            Kind::Group(members) => (members.iter().map(datum).collect::<Vec<_>>())
                .prop_map(Datum::Group)
                .boxed(),
            Kind::Map => prop::collection::vec((text(), item(true)), 0..4)
                .prop_map(Datum::Map)
                .boxed(),
            Kind::List { nulls } => prop::collection::vec(item(*nulls), 0..4)
                .prop_map(Datum::List)
                .boxed(),
        };
        match f.optional {
            true => prop_oneof![1 => Just(Datum::Null), 3 => value].boxed(),
            false => value,
        }
    }

    fn options() -> impl Strategy<Value = Options> {
        let zstd = prop::sample::select(vec![None, Some(1), Some(3)]);
        let page = prop::sample::select(vec![1, 40, PAGE_BYTES]);
        (zstd, page, any::<bool>(), any::<bool>()).prop_map(|(zstd, page, dictionary, bloom)| {
            Options {
                zstd,
                page,
                dictionary,
                bloom,
            }
        })
    }

    /// A schema (past 15 elements too, thrift's long list), its rows and its leaves' options.
    pub fn table() -> impl Strategy<Value = (Vec<Field>, Vec<Row>, Vec<Options>)> {
        prop::collection::vec((kind(), any::<bool>()), 1..18)
            .prop_map(fields_of)
            .prop_flat_map(|fields| {
                let row: Vec<_> = fields.iter().map(datum).collect();
                let leaves = Schema::new("m", &fields).leaves().len();
                (
                    Just(fields),
                    prop::collection::vec(row, 0..40),
                    prop::collection::vec(options(), leaves),
                )
            })
    }

    /// What a file says of each column: its leaf, value and null counts, statistics and filter.
    fn said(file: &Bytes) -> Vec<String> {
        let filters = ReaderProperties::builder()
            .set_read_bloom_filter(true)
            .build();
        let o = ReadOptionsBuilder::new()
            .with_reader_properties(filters)
            .build();
        let r = SerializedFileReader::new_with_options(file.clone(), o).unwrap();
        let g = r.get_row_group(0).unwrap();
        (g.metadata().columns().iter().enumerate())
            .map(|(i, c)| {
                let s = c.statistics().unwrap();
                let d = c.column_descr();
                let filter = g.get_column_bloom_filter(i).map(|f| {
                    let mut b = vec![];
                    f.write(&mut b).unwrap();
                    b
                });
                // (where the two differ. Of doubles the library leaves a zero's sign as it finds
                // it, and bounds what of a column is no NaN, with a count of them:
                // `a_zero_s_bounds_are_both_zeros_and_a_column_with_a_nan_has_none`. A long
                // value it cannot count up it says whole: `a_bound_is_never_long`)
                let double = c.column_type() == parquet::basic::Type::DOUBLE;
                let nan = s.nan_count_opt().is_some_and(|n| n > 0);
                let bound = |b: Option<&[u8]>, exact| match b.map(<[u8]>::to_vec) {
                    Some(b) if nan || b.len() > 64 => None,
                    Some(b) if double => {
                        let v = f64::from_le_bytes(b[..].try_into().unwrap());
                        Some(((v + 0.0).to_le_bytes().to_vec(), exact))
                    }
                    b => b.map(|b| (b, exact)),
                };
                format!(
                    "{} {:?} {} {} {} {} nulls {:?} from {:?} to {:?} filter {filter:?}",
                    c.column_path().string(),
                    d.physical_type(),
                    d.converted_type(),
                    d.max_def_level(),
                    d.max_rep_level(),
                    c.num_values(),
                    s.null_count_opt(),
                    bound(s.min_bytes_opt(), s.min_is_exact()),
                    bound(s.max_bytes_opt(), s.max_is_exact()),
                )
            })
            .collect()
    }

    proptest! {
        /// Why: a file only this crate reads is no export. The library reads the rows that
        /// were written, whatever their schema, pages, dictionaries and compression, and each
        /// column's statistics and Bloom filter are the ones it writes of the same rows: an
        /// engine skips a file by them, so one that is wrong loses rows.
        #[test]
        fn what_is_written_the_library_reads_and_would_have_said((fields, rows, o) in table()) {
            let file = ours(&fields, &rows, &o).unwrap();
            prop_assert_eq!(read(&file), rows.clone());
            if !rows.is_empty() {
                prop_assert_eq!(said(&file), said(&library(&fields, &rows, &o)));
                is_as_its_footer_says(&file);
            }
        }
    }

    /// Why: `0.0 = -0.0`, so a filter by one must find the other: Parquet has a zero say, as
    /// the least of a column, that it may be the negative one, and as the greatest the
    /// positive. A NaN is above every number to Spark and DuckDB and is in no bound: a column
    /// that holds one has none, or `d > 5` would skip the file and lose it.
    #[test]
    fn a_zero_s_bounds_are_both_zeros_and_a_column_with_a_nan_has_none() {
        for (values, want) in [
            (vec![0.0], Some((-0.0, 0.0))),
            (vec![-0.0], Some((-0.0, 0.0))),
            (vec![0.0, 1.0, 2.0], Some((-0.0, 2.0))),
            (vec![0.0, f64::NAN, 2.0], None),
            (vec![f64::NAN, 2.0], None),
            (vec![f64::NAN], None),
        ] {
            let values = values.iter().map(|v: &f64| Datum::Double(v.to_bits()));
            let (file, _) = one(Kind::Double, false, values.collect(), O);
            let r = SerializedFileReader::new(file).unwrap();
            let s = r.metadata().row_group(0).column(0).statistics().unwrap();
            let bytes = |b: Option<&[u8]>| b.map(<[u8]>::to_vec);
            let want = want.map(|(a, b): (f64, f64)| (a.to_le_bytes(), b.to_le_bytes()));
            assert_eq!(bytes(s.min_bytes_opt()), want.map(|w| w.0.to_vec()));
            assert_eq!(bytes(s.max_bytes_opt()), want.map(|w| w.1.to_vec()));
        }
    }

    /// Why: a footer is read whole, and one of a hundred megabytes by no engine: a value that is
    /// long and cannot be counted up (all of its first bytes the greatest) leaves its column
    /// without a greatest, not with itself.
    #[test]
    fn a_bound_is_never_long() {
        for (kind, long) in [
            (Kind::Bytes, Datum::Bytes(vec![0xff; 65])),
            (Kind::Text, Datum::Text("\u{10ffff}".repeat(17))),
        ] {
            let (file, _) = one(kind, false, vec![long], O);
            let r = SerializedFileReader::new(file).unwrap();
            let s = r.metadata().row_group(0).column(0).statistics().unwrap();
            assert_eq!(s.min_bytes_opt().map(<[u8]>::len), Some(64));
            assert_eq!((s.min_is_exact(), s.max_bytes_opt()), (false, None));
        }
    }

    /// What a file's footer says of where its columns are and what they are made of, held
    /// against its pages: an engine plans its reads and skips dictionaries by it.
    fn is_as_its_footer_says(file: &Bytes) {
        let mut m = ParquetMetaDataReader::new().with_metadata_options(Some(
            ParquetMetaDataOptions::new().with_encoding_stats_as_mask(false),
        ));
        m.try_parse(file).unwrap();
        let m = m.finish().unwrap();
        let g = m.row_group(0);
        let mut at = 4;
        assert_eq!(g.file_offset(), Some(at));
        for (i, c) in g.columns().iter().enumerate() {
            let r = SerializedFileReader::new(file.clone()).unwrap();
            let r = r.get_row_group(0).unwrap();
            let pages: Vec<_> = (r.get_column_page_reader(i).unwrap())
                .map(Result::unwrap)
                .collect();
            let mut stats: Vec<PageEncodingStats> = vec![];
            for p in &pages {
                let (page_type, encoding) = (p.page_type(), p.encoding());
                match stats
                    .iter_mut()
                    .find(|s| (s.page_type, s.encoding) == (page_type, encoding))
                {
                    Some(s) => s.count += 1,
                    None => stats.push(PageEncodingStats {
                        page_type,
                        encoding,
                        count: 1,
                    }),
                }
            }
            assert_eq!(c.page_encoding_stats().cloned().unwrap_or_default(), stats);
            let indexed = pages
                .iter()
                .any(|p| p.encoding() == Encoding::RLE_DICTIONARY);
            let mut encodings = vec![Encoding::PLAIN, Encoding::RLE];
            encodings.extend(indexed.then_some(Encoding::RLE_DICTIONARY));
            assert_eq!(c.encodings().collect::<Vec<_>>(), encodings);
            assert_eq!(c.dictionary_page_offset(), indexed.then_some(at));
            if !indexed {
                assert_eq!(c.data_page_offset(), at);
            }
            // (its pages' bytes, and a header of some 20 before each)
            let raw: usize = pages.iter().map(|p| p.buffer().len()).sum();
            let headers = c.uncompressed_size() - raw as i64;
            let n = pages.len() as i64;
            assert!(
                (n * 10..=n * 40).contains(&headers),
                "{headers} of {n} pages"
            );
            if c.compression() == Compression::UNCOMPRESSED {
                assert_eq!(c.uncompressed_size(), c.compressed_size());
            }
            at += c.compressed_size();
        }
        let sum = |f: fn(&ColumnChunkMetaData) -> i64| g.columns().iter().map(f).sum::<i64>();
        assert_eq!(g.compressed_size(), sum(|c| c.compressed_size()));
        assert_eq!(g.total_byte_size(), sum(|c| c.uncompressed_size()));
        let orders = m.file_metadata().column_orders().unwrap();
        assert_eq!(orders.len(), g.columns().len());
    }

    /// The pages of a file's column: each its type, its encoding and its values.
    fn pages(file: &Bytes, column: usize) -> Vec<(PageType, Encoding, u32)> {
        let r = SerializedFileReader::new(file.clone()).unwrap();
        let pages = r.get_row_group(0).unwrap().get_column_page_reader(column);
        (pages.unwrap().map(Result::unwrap))
            .map(|p| (p.page_type(), p.encoding(), p.num_values()))
            .collect()
    }

    fn one(kind: Kind, optional: bool, values: Vec<Datum>, o: Options) -> (Bytes, Vec<Row>) {
        let fields = fields_of(vec![(kind, optional)]);
        let rows: Vec<Row> = values.into_iter().map(|v| vec![v]).collect();
        (ours(&fields, &rows, &[o]).unwrap(), rows)
    }

    /// Why: a dictionary is what makes a column of a few values small, and one of many values
    /// only costs: it holds the first of them up to its bound while they repeat, what follows
    /// is PLAIN, and a column it does not make smaller has none.
    #[test]
    fn a_dictionary_is_written_where_it_pays_and_to_its_bound() {
        const D: (PageType, Encoding) = (PageType::DICTIONARY_PAGE, Encoding::PLAIN);
        const INDEXED: (PageType, Encoding) = (PageType::DATA_PAGE, Encoding::RLE_DICTIONARY);
        const PLAIN: (PageType, Encoding) = (PageType::DATA_PAGE, Encoding::PLAIN);
        let text = |n: usize| Datum::Text(format!("{n:01020}"));
        let kinds = |file: &Bytes| -> Vec<_> {
            let mut p: Vec<_> = pages(file, 0).iter().map(|p| (p.0, p.1)).collect();
            p.dedup();
            p
        };
        // (1 KiB each of 1024: the dictionary is at its bound with the last of them)
        let twice = (0..1023).flat_map(|n| [text(n), text(n)]);
        let (file, rows) = one(Kind::Text, false, twice.clone().collect(), O);
        assert_eq!((kinds(&file), read(&file)), (vec![D, INDEXED], rows));
        assert_eq!(pages(&file, 0)[0].2, 1023);
        // (past it, each PLAIN)
        let more = twice.chain((5000..7000).map(text));
        let (file, rows) = one(Kind::Text, false, more.collect(), O);
        assert_eq!((kinds(&file), read(&file)), (vec![D, INDEXED, PLAIN], rows));
        assert_eq!(pages(&file, 0)[0].2, 1024);
        assert_eq!(pages(&file, 0)[1].2, 2047);
        // (both are in the footer: Spark skips a file whose dictionary lacks a value, if it
        // hears of no other pages)
        is_as_its_footer_says(&file);
        // (each its own: none, and one that is not to be tried)
        let (file, rows) = one(Kind::Text, false, (0..3000).map(text).collect(), O);
        assert_eq!((kinds(&file), read(&file)), (vec![PLAIN], rows));
        let same = vec![Datum::Long(7); 100];
        assert_eq!(
            kinds(&one(Kind::Long, false, same.clone(), O).0),
            [D, INDEXED]
        );
        let untried = Options {
            dictionary: false,
            ..O
        };
        assert_eq!(kinds(&one(Kind::Long, false, same, untried).0), [PLAIN]);
        // (four of five values, eight bytes each, are less than the five)
        let few = [0, 1, 2, 3, 3]
            .map(|n| Datum::Double(f64::from(n).to_bits()))
            .to_vec();
        assert_eq!(kinds(&one(Kind::Double, false, few, O).0), [D, INDEXED]);
        // (of booleans never: Spark and pyarrow refuse the file, though the library reads it)
        let same = vec![Datum::Bool(true); 100];
        assert_eq!(kinds(&one(Kind::Bool, false, same, O).0), [PLAIN]);
    }

    /// Why: a page is what a reader holds at once: one ends at the row that fills it, by its
    /// bytes, or by its rows where they have none (nulls, indices); a row is never cut.
    #[test]
    fn a_page_ends_with_the_row_that_fills_it() {
        let values = |file: &Bytes| pages(file, 0).iter().map(|p| p.2).collect::<Vec<_>>();
        let plain = Options {
            dictionary: false,
            page: 64,
            ..O
        };
        let (file, _) = one(Kind::Long, false, (0..20).map(Datum::Long).collect(), plain);
        assert_eq!(values(&file), [8, 8, 4]);
        let rows = (1 << 17) + 10;
        for (kind, value, dictionary) in [
            (Kind::Long, Datum::Null, false),
            (Kind::Long, Datum::Long(1), true),
        ] {
            let o = Options { dictionary, ..O };
            let (file, rows) = one(kind, true, vec![value; rows], o);
            let data = values(&file);
            assert_eq!(data[data.len() - 2..], [1 << 17, 10]);
            assert!(read(&file) == rows);
        }
        // (a row of many items, in a page and in a dictionary's)
        let list = |n: usize| Datum::List(vec![Some("same".into()); n]);
        for (dictionary, page) in [(true, PAGE_BYTES), (false, 16)] {
            let o = Options {
                dictionary,
                page,
                ..O
            };
            let lists = vec![list((1 << 17) - 1), list(3), list(2)];
            let (file, rows) = one(Kind::List { nulls: false }, false, lists, o);
            let data: Vec<u32> = values(&file).into_iter().filter(|&n| n > 1).collect();
            let want = match dictionary {
                true => vec![(1 << 17) + 2, 2],
                false => vec![(1 << 17) - 1, 3, 2],
            };
            assert_eq!((data, read(&file)), (want, rows));
        }
    }

    /// Why: a column of the wrong values would be a file that reads as other rows, or none: it
    /// is refused, by name, and so is a file that lacks one.
    #[test]
    fn a_column_that_is_not_its_schema_s_is_refused() {
        let cell = |rep, def, value| Cell { rep, def, value };
        let column = |cells: &[Cell<i64>]| {
            let fields = [Field::optional("a", Kind::Long)];
            let mut w = Writer::new(Schema::new("m", &fields), 2).unwrap();
            w.column(O, cells.iter().copied())
                .map_err(|e| format!("{e:#}"))
        };
        column(&[Cell::maybe(Some(1)), Cell::maybe(None)]).unwrap();
        for (bad, why) in [
            (vec![Cell::maybe(Some(1))], "a column of 1 rows"),
            (vec![Cell::maybe(Some(1)); 3], "a column of 3 rows"),
            (vec![cell(0, 1, None); 2], "at levels 0 and 1"),
            (vec![cell(0, 0, Some(1)); 2], "at levels 0 and 0"),
            (vec![cell(0, 2, None); 2], "at levels 0 and 2"),
            (vec![cell(1, 1, Some(1)); 2], "at levels 1 and 1"),
        ] {
            let e = column(&bad).unwrap_err();
            assert!(e.starts_with("column a: ") && e.contains(why), "{e}");
        }
        let fields = [Field::required("l", Kind::List { nulls: false })];
        let w = || Writer::new(Schema::new("m", &fields), 1).unwrap();
        let within = Cell {
            rep: 1,
            def: 1,
            value: Some(&b"x"[..]),
        };
        let e = w().column(O, std::iter::once(within)).unwrap_err();
        assert!(format!("{e:#}").contains("begins within a row"), "{e:#}");
        let e = w().column(O, [Cell::of(1i64)].into_iter()).unwrap_err();
        assert!(format!("{e:#}").contains("Long values in a column of Bytes"));
        assert!(w().finish().is_err());
        let mut full = w();
        let empty = || Cell::<&[u8]>::items(Some([].into_iter()), 0, false);
        full.column(O, empty()).unwrap();
        assert!(full.column(O, empty()).is_err());
    }

    /// Why: an Iceberg table's reader finds a column by its field id, and Spark takes a
    /// column's statistics only of a writer whose name it can parse.
    #[test]
    fn a_file_says_its_field_ids_and_who_wrote_it() {
        let fields = [Field::required("a", Kind::Long).id(7)];
        let file = ours(&fields, &[vec![Datum::Long(1)]], &[O]).unwrap();
        let r = SerializedFileReader::new(file).unwrap();
        let m = r.metadata().file_metadata();
        let id = m.schema().get_fields()[0].get_basic_info().id();
        let by = concat!("leader0 version ", env!("CARGO_PKG_VERSION"));
        assert_eq!((id, m.created_by()), (7, Some(by)));
    }

    /// Why: a filter is made for a value a row, and is most of a small file where the column
    /// repeats: it is made smaller as the library makes it, and holds every value still.
    #[test]
    fn a_filter_is_as_large_as_its_values_need() {
        let fields = [Field::required("a", Kind::Text)];
        let bloom = [Options { bloom: true, ..O }];
        for different in [1, 37, 1000, 5000, 20_000] {
            let rows: Vec<Row> = (0..20_000)
                .map(|n| vec![Datum::Text(format!("id-{}", n % different))])
                .collect();
            let file = ours(&fields, &rows, &bloom).unwrap();
            assert!(said(&file) == said(&library(&fields, &rows, &bloom)));
        }
    }

    /// Files for `engines.py`, in the directory `LEADER0_ENGINES`: of each shape, the rows as
    /// this crate writes them and as the library does.
    #[test]
    #[ignore = "its files are for engines.py"]
    fn files_for_the_engines() {
        let dir = std::path::PathBuf::from(std::env::var("LEADER0_ENGINES").unwrap());
        let text = |s: String| Datum::Text(s);
        let long = |n: u64| Datum::Long(n as i64);
        let maybe = |there: bool, d: Datum| if there { d } else { Datum::Null };
        let double = |n: u64| {
            if n % 1000 == 1 {
                f64::NAN
            } else {
                n as f64 / 8.0
            }
        };
        let map = |n: u64| {
            let value = |k: u64| (n + k).is_multiple_of(3).then(|| format!("v{n}"));
            Datum::Map((0..n % 4).map(|k| (format!("k{k}"), value(k))).collect())
        };
        let list = |n: u64, nulls: bool| {
            let item = |k: u64| (!nulls || k != 1).then(|| format!("e{}", n % 50 + k));
            Datum::List((0..n % 3).map(item).collect())
        };
        // (a table's file: its envelope, then a promoted column of each kind)
        let mut data = vec![
            Field::required("stream", Kind::Text),
            Field::required("seq", Kind::Long),
            Field::required("key", Kind::Bytes),
            Field::required("payload", Kind::Bytes),
        ];
        let promoted = [Kind::Text, Kind::Long, Kind::Double, Kind::Bool, Kind::Map];
        let promoted = promoted.into_iter().chain([Kind::List { nulls: false }]);
        data.extend(
            (0..)
                .zip(promoted)
                .map(|(i, k)| Field::optional(&format!("c{i}"), k)),
        );
        // (one that fills its dictionary, and goes on)
        data.push(Field::required("over", Kind::Text));
        let rows = |n: u64| -> Vec<Row> {
            (0..n)
                .map(|n| {
                    vec![
                        text(format!("s-{}", n / 1000)),
                        long(n),
                        Datum::Bytes(format!("k{}", n * 7919 % 100_003).into_bytes()),
                        Datum::Bytes([&n.to_le_bytes()[..], &[b'x'; 300]].concat()),
                        maybe(n % 7 > 0, text(format!("café {}", n % 90))),
                        maybe(n % 5 > 0, long(n * n)),
                        maybe(n % 4 > 0, Datum::Double(double(n).to_bits())),
                        maybe(n % 3 > 0, Datum::Bool(n % 2 == 0)),
                        maybe(n % 6 > 0, map(n)),
                        maybe(n % 8 > 0, list(n, false)),
                        text(format!("{:0400}", n / 2)),
                    ]
                })
                .collect()
        };
        // (a table's checkpoint: a group a row, the others not there)
        let checkpoint = vec![
            Field::optional(
                "add",
                Kind::Group(vec![
                    Field::optional("path", Kind::Text),
                    Field::optional("values", Kind::Map),
                    Field::optional("size", Kind::Long),
                    Field::optional("change", Kind::Bool),
                ]),
            ),
            Field::optional(
                "meta",
                Kind::Group(vec![
                    Field::optional(
                        "format",
                        Kind::Group(vec![
                            Field::optional("provider", Kind::Text),
                            Field::optional("options", Kind::Map),
                        ]),
                    ),
                    Field::optional("columns", Kind::List { nulls: true }),
                ]),
            ),
            Field::optional(
                "protocol",
                Kind::Group(vec![Field::optional("reader", Kind::Int)]),
            ),
        ];
        let actions: Vec<Row> = (0..300u64)
            .map(|n| {
                let add = vec![text(format!("f{n}")), map(n), long(n), Datum::Bool(true)];
                let format = Datum::Group(vec![text("parquet".into()), map(n)]);
                vec![
                    maybe(n % 3 == 0, Datum::Group(add)),
                    maybe(n % 3 == 1, Datum::Group(vec![format, list(n, true)])),
                    maybe(n % 3 == 2, Datum::Group(vec![Datum::Int(n as i32)])),
                ]
            })
            .collect();
        let ids: Vec<Field> = (data[..8].iter().zip(1..))
            .map(|(f, id)| f.clone().id(id))
            .collect();
        let scalars: Vec<Row> = rows(50).into_iter().map(|r| r[..8].to_vec()).collect();
        let stored = Options { zstd: None, ..O };
        let bloom = Options { bloom: true, ..O };
        for (name, fields, rows, o) in [
            ("data", &data, rows(12_000), bloom),
            ("ids", &ids, scalars, O),
            ("checkpoint", &checkpoint, actions, stored),
        ] {
            let o = vec![o; Schema::new("m", fields).leaves().len()];
            let file = |by| dir.join(format!("{name}.{by}.parquet"));
            std::fs::write(file("ours"), ours(fields, &rows, &o).unwrap()).unwrap();
            std::fs::write(file("library"), library(fields, &rows, &o)).unwrap();
        }
    }
}
