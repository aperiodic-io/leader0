"""Check both exports and time identical local DuckDB queries."""
import statistics
import sys
import tempfile
import time
from pathlib import Path

import duckdb

root = Path(sys.argv[1])
fenced = sys.argv[2:] == ["--fenced"]
layouts = ("shared", "fenced") if fenced else ("delta", "segments", "repacked")
db = duckdb.connect()
db.execute("SET threads=4")
print("DuckDB", duckdb.__version__)
print("logs layout files parquet_bytes explain_ms aggregate_ms writer_ms")


def parquet(folder):
    glob = str(folder / "**/*.parquet").replace("'", "''")
    return f"read_parquet('{glob}', hive_partitioning=false)"


for logs in (1, 100, 1000, 5000):
    expected = min(logs, 1000) * 3000
    reference = None
    for layout in layouts:
        folder = root / str(logs) / layout
        if layout == "repacked":
            scratch = tempfile.TemporaryDirectory()
            folder = Path(scratch.name)
            source = parquet(root / str(logs) / "segments")
            start = time.perf_counter()
            db.execute(f"COPY (SELECT * FROM {source}) TO '{folder}/all.parquet' "
                       "(FORMAT PARQUET, COMPRESSION ZSTD)")
            print(logs, "rewrite_ms", round((time.perf_counter()-start)*1000, 2))
        files = [p for p in folder.rglob("*.parquet") if "_delta_log" not in p.parts]
        assert files, folder
        if layout == "segments":
            assert len(files) == logs
        source = parquet(folder)
        # No compaction, checkpoints or removes in this single-pass baseline.
        # Two replicas can have different local acceptance times.
        clock = "" if fenced else "accept_ms,"
        if fenced:
            end = 600 if logs == 5000 else 3000
            assert db.execute(f"""
                SELECT count(*) FROM (
                  SELECT stream,writer,epoch FROM {source} GROUP BY ALL
                  HAVING min(seq)=0 AND max(seq)={end-1}
                     AND count(*)={end} AND count(distinct seq)={end}
                )""").fetchone() == (logs,)
        check = db.execute(f"SELECT count(*), bit_xor(hash(stream,writer,epoch,seq,"
                           f"event_time_us,{clock}key,payload)) FROM {source}").fetchone()
        assert check[0] == expected and reference in (None, check), check
        reference = check

        def median(sql):
            times = []
            for _ in range(6):
                start = time.perf_counter()
                db.execute(sql).fetchall()
                times.append((time.perf_counter() - start) * 1000)
            return round(statistics.median(times[1:]), 2)

        query = f"SELECT sum(seq), sum(octet_length(payload)) FROM {source}"
        if layout == "segments":
            narrow = parquet(folder / "segments-v1/topic=trades/log-w0000-*")
            assert db.execute(f"SELECT count(*) FROM {narrow}").fetchone() == (3000,)
            print(logs, "writer_path_ms", median(query.replace(source, narrow)))
        print(logs, layout, len(files), sum(p.stat().st_size for p in files),
              median("EXPLAIN " + query), median(query),
              median(query + " WHERE writer = 'w0000'"), flush=True)
