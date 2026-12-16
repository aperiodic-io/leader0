"""Check and time identical DuckDB queries over the three export formats."""
import statistics
import sys
import time
from pathlib import Path

import duckdb

root = Path(sys.argv[1])
db = duckdb.connect()
db.execute("SET threads=4")
for ext in ("delta", "iceberg"):
    db.execute(f"INSTALL {ext}; LOAD {ext}")
print("DuckDB", duckdb.__version__)
print("logs format explain_ms aggregate_ms writer_ms rows hash")


def source(folder, kind):
    if kind == "delta":
        return f"delta_scan('{folder / 'delta'}')"
    if kind == "iceberg":
        return f"iceberg_scan('{folder / 'iceberg'}')"
    glob = str(folder / "parquet" / "segments-v1" / "**" / "*.parquet").replace("'", "''")
    return f"read_parquet('{glob}', hive_partitioning=false)"


for logs in (1, 100, 1000, 5000):
    folder = root / str(logs)
    if not folder.exists():
        continue
    expected = logs * (600 if logs == 5000 else 3000)
    reference = None
    for kind in ("delta", "iceberg", "parquet"):
        src = source(folder, kind)
        cols = "stream, writer, epoch, seq, event_time_us, accept_ms, key, payload"
        check = db.execute(
            f"SELECT count(*), bit_xor(hash({cols})) FROM {src}"
        ).fetchone()
        assert check[0] == expected, (logs, kind, check, expected)
        assert reference in (None, check), (logs, kind, check, reference)
        reference = check

        def median(sql):
            times = []
            for _ in range(6):
                start = time.perf_counter()
                db.execute(sql).fetchall()
                times.append((time.perf_counter() - start) * 1000)
            return round(statistics.median(times[1:]), 2)

        query = f"SELECT sum(seq), sum(octet_length(payload)) FROM {src}"
        print(
            logs,
            kind,
            median("EXPLAIN " + query),
            median(query),
            median(query + " WHERE writer = 'w0000'"),
            check[0],
            check[1],
            flush=True,
        )
