# Iceberg cross-reader POC

`compare-iceberg` uses the official Apache Iceberg Rust crate 0.10.1 to:

- `read <table-dir>`: load Leader0's native Iceberg export through `StaticTable` and scan it
  with Arrow, printing row count, sequence sum and elapsed time.
- `write <dir> [rows]`: create an Iceberg v2 table with the official writer in a memory catalog
  backed by local files, fast-append one data file, and print write/commit timings; the resulting
  metadata file can be read with DuckDB `iceberg_scan`.

Measured locally: `read` of the 100-log Leader0 fixture returned `rows=300000
seq_sum=449850000` (matching the fixture); the official 1,000-row table was read by DuckDB
2.0.1 (`count=1000`, `sum(seq)=499500`). Fresh release build took ~112 s and produced a 24 MB
stripped binary, one reason the node's production path uses its lightweight native writer
(`crates/node/src/export/iceberg.rs`) with only `apache-avro`. Full results are in
[docs/EXPORT-FORMATS.md](../../docs/EXPORT-FORMATS.md).

```sh
cd bench/iceberg
cargo run --offline --release -- read /path/to/table
cargo run --offline --release -- write /tmp/official-iceberg 1000
```
