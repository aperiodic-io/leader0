#![no_main]
//! A file of the export's tables, as a compaction reads it from a store others write to: every
//! column of any bytes is read or refused, within the reader's limits.
use leader0_tables::reader::{File, Limits, VALUE_BYTES, Value};
use libfuzzer_sys::fuzz_target;

const LIMITS: Limits = Limits {
    page: 1 << 20,
    decoded: 1 << 24,
};

fuzz_target!(|data: &[u8]| {
    let Ok(mut file) = File::open(data, LIMITS) else {
        return;
    };
    let (rows, fields) = (file.rows(), file.fields());
    assert!(fields.iter().all(|f| f.name.len() <= data.len()));
    let mut decoded = 0;
    for leaf in 0..fields.last().map_or(0, |f| f.leaves.end) {
        let mut next = 0;
        let read = file.column(leaf, |row, c| {
            assert!(
                row < rows && row + 1 >= next,
                "a row past its file's, or out of order"
            );
            next = row + 1;
            decoded += VALUE_BYTES;
            if let Some(Value::Bytes(b)) = c.value {
                decoded += b.len() as u64;
            }
            Ok(())
        });
        assert!(
            read.is_err() || next == rows,
            "a column of {next} rows of {rows}"
        );
    }
    assert!(decoded <= LIMITS.decoded, "{decoded} bytes decoded");
});
