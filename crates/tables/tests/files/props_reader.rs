//! What this crate reads, of its own files and of the `parquet` crate's.

use crate::props::table;
use crate::shapes::{Datum, Layout, library_as, ours, shred};
use leader0_tables::reader::{File, Limits, Value};
use leader0_tables::schema::Kind;
use leader0_tables::writer::Cell;
use proptest::prelude::*;

const LIMITS: Limits = Limits {
    page: 1 << 20,
    decoded: 1 << 30,
};

/// Each row's cells, each with its leaf.
type Rows = Vec<Vec<(usize, Cell<Datum>)>>;

/// Every column's cells, each with its row, of every field of a file.
fn read(file: &[u8], limits: Limits) -> anyhow::Result<Rows> {
    fn texts(kind: &Kind, out: &mut Vec<bool>) {
        match kind {
            Kind::Group(m) => m.iter().for_each(|f| texts(&f.kind, out)),
            Kind::Map => out.extend([true, true]),
            kind => out.push(matches!(kind, Kind::Text | Kind::List { .. })),
        }
    }
    let mut f = File::open(file, limits)?;
    let mut text = vec![];
    for x in f.fields() {
        match x.kind {
            Some(kind) => texts(&kind, &mut text),
            None => text.resize(x.leaves.end, false),
        }
    }
    let mut columns = vec![];
    for (leaf, text) in text.into_iter().enumerate() {
        let mut cells = vec![];
        f.column(leaf, |row, c| {
            let datum = |v: Value<'_>| match v {
                Value::Bool(v) => Datum::Bool(v),
                Value::Int(v) => Datum::Int(v),
                Value::Long(v) => Datum::Long(v),
                Value::Double(v) => Datum::Double(v.to_bits()),
                Value::Bytes(v) if text => Datum::Text(String::from_utf8_lossy(v).into()),
                Value::Bytes(v) => Datum::Bytes(v.to_vec()),
                Value::Other => Datum::Null,
            };
            let value = c.value.map(datum);
            let (rep, def) = (c.rep, c.def);
            cells.push((row, Cell { rep, def, value }));
            Ok(())
        })?;
        columns.push(cells);
    }
    Ok(columns)
}

fn layout() -> impl Strategy<Value = Layout> {
    let n = || prop::sample::select(vec![1, 3, 20_000]);
    (any::<bool>(), n(), n()).prop_map(|(v2, page, group)| Layout { v2, page, group })
}

proptest! {
    /// Why: the tables are the operator's, and hold files of the `parquet` crate's from before
    /// this crate wrote them, and of other engines': each cell of each is read as it was
    /// written, whatever the schema, the pages (of either version), the dictionaries, the
    /// compression and the row groups.
    #[test]
    fn what_either_writes_is_read((fields, rows, o) in table(), layout in layout()) {
        for file in [ours(&fields, &rows, &o).unwrap(), library_as(&fields, &rows, &o, layout)] {
            let f = File::open(&file, LIMITS).unwrap();
            prop_assert_eq!(f.rows(), rows.len());
            prop_assert_eq!(f.fields().len(), fields.len());
            for (got, want) in f.fields().iter().zip(&fields) {
                prop_assert_eq!(got.name, &want.name);
                prop_assert_eq!(got.def, u8::from(want.optional));
                prop_assert_eq!(got.kind.as_ref(), Some(&want.kind));
            }
            let mut want = vec![];
            for cells in shred(&fields, &rows) {
                let mut row = 0;
                want.push(cells.into_iter().map(|c| {
                    row += usize::from(c.rep == 0);
                    (row - 1, c)
                }).collect::<Vec<_>>());
            }
            let got = read(&file, LIMITS).unwrap();
            // (compared as text: a cell has no equality)
            prop_assert_eq!(format!("{got:?}"), format!("{want:?}"));
        }
    }

    /// Why: a file comes from a store that others write to, and a pass that panics ends the
    /// export: a file with any bytes changed, or cut, is read or refused.
    #[test]
    fn a_damaged_file_is_read_or_refused(
        (fields, rows, o) in table(),
        layout in layout(),
        flips in prop::collection::vec((any::<prop::sample::Index>(), 1..=255u8), 1..4),
        cut in any::<prop::sample::Index>(),
    ) {
        for file in [ours(&fields, &rows, &o).unwrap(), library_as(&fields, &rows, &o, layout)] {
            let mut damaged = file.to_vec();
            for (at, bits) in &flips {
                damaged[at.index(file.len())] ^= bits;
            }
            let limits = Limits { decoded: 1 << 24, ..LIMITS };
            let _ = read(&damaged, limits);
            prop_assert!(read(&file[..cut.index(file.len())], limits).is_err());
        }
    }
}

/// Why (independent review): the files of this crate's and the library's writers all say their
/// levels alike, and Spark's (parquet-mr) do not: every checkpoint it wrote was refused.
/// `spark.zstd.parquet` is one as Spark 4.3 writes it (12 rows: a protocol, a metaData, a txn
/// and nine adds, their statistics as columns too, of types this reader has not; pages of five
/// rows).
#[test]
fn a_file_spark_wrote_is_read() {
    let file = include_bytes!("spark.zstd.parquet");
    let limits = Limits {
        page: 1 << 20,
        decoded: 1 << 20,
    };
    let mut f = File::open(file, limits).unwrap();
    assert_eq!(f.rows(), 12);
    let leaves = f.fields().last().unwrap().leaves.end;
    let mut texts = vec![];
    for leaf in 0..leaves {
        f.column(leaf, |row, c| {
            if let Some(Value::Bytes(_)) = c.value {
                texts.push((row, c.text()?.unwrap().to_string()));
            }
            Ok(())
        })
        .unwrap();
    }
    let has = |row, text: &str| texts.contains(&(row, text.to_string()));
    assert!(has(2, "leader0:x") && has(1, "parquet"));
    for i in 0..9 {
        assert!(has(3 + i, &format!("{{\"numRecords\":{i}}}")));
        let day = format!("2026-01-0{}", 1 + i % 3);
        assert_eq!(has(3 + i, &day), i > 0);
    }
}
