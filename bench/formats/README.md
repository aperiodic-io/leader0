# Export format benchmark

Fixtures: `crates/node/tests/export_formats_bench.rs` writes the same WAL fixture to
`delta`, `iceberg` and `parquet` (the three `ExportConfig::format` values) with the Gate 5
payload (`bench/segments/workload.rs`). Query script: `query.py` (DuckDB 2.0.1, delta and
iceberg extensions). Results and interpretation are in [docs/EXPORT-FORMATS.md](../../docs/EXPORT-FORMATS.md).

```sh
export FORMAT_BENCH=$(mktemp -d)
CARGO_PROFILE_RELEASE_DEBUG=0 FORMAT_BENCH=$FORMAT_BENCH FORMAT_LOGS=1,100,1000 \
  cargo test --release --offline -p leader0-node --features export \
  --test export_formats_bench -- --ignored --nocapture
python3 -m venv "$FORMAT_BENCH/venv"
"$FORMAT_BENCH/venv/bin/pip" install duckdb==2.0.1
"$FORMAT_BENCH/venv/bin/python" bench/formats/query.py "$FORMAT_BENCH"
```

Use `FORMAT_LOGS=5000` separately for the epoch-churn case (takes a few minutes; the
segments run is dominated by thousands of conditional PUTs).
