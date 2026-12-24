#!/usr/bin/env python3
"""Reads crates/tables' Parquet files with four engines that are not ours, each beside the
`parquet` crate's file of the same rows, and holds them to the same types and rows:

    mkdir files && LEADER0_ENGINES=$PWD/files cargo test -p leader0-tables -- --ignored
    crates/tables/engines.py files duckdb|pyarrow|delta-rs|spark...

(needs `pip install duckdb pyarrow deltalake pyspark`, and Java for the last)
"""

import json
import math
import pathlib
import shutil
import sys
import tempfile


# Filters of the tables' files, each with the rows it is to find: an engine answers them by a
# file's statistics, dictionaries and Bloom filters, and one that is wrong loses rows. (A NaN is
# above every number to these engines. `over`'s 5000 is past its dictionary.)
FILTERS = {
    "seq = 7": lambda r: r["seq"] == 7,
    "c0 = 'caf\u00e9 5'": lambda r: r["c0"] == "caf\u00e9 5",
    "c0 = 'none'": lambda r: r["c0"] == "none",
    "c2 > 1e9": lambda r: r["c2"] is not None and math.isnan(r["c2"]),
    f"over = '{5000:0400}'": lambda r: r["over"] == f"{5000:0400}",
}


def hold_filters(names, rows, count):
    rows = [dict(zip(names, r)) for r in rows]
    for f, holds in FILTERS.items():
        if f.split()[0] in names:
            got, want = count(f), sum(map(holds, rows))
            assert got == want, f"{f[:40]}: {got} rows of {want}"


def duckdb(path):
    import duckdb

    r = duckdb.sql(f"select * from read_parquet('{path}')")
    rows = r.fetchall()
    count = lambda f: duckdb.sql(f"select count(*) from read_parquet('{path}') where {f}").fetchall()[0][0]
    hold_filters(r.columns, rows, count)
    return r.columns, [str(t) for t in r.types], rows


def rows_of(table):
    table.validate(full=True)
    rows = list(zip(*[c.to_pylist() for c in table.columns]))
    return table.column_names, [str(f.type) for f in table.schema], rows


def pyarrow(path):
    import pyarrow.parquet

    return rows_of(pyarrow.parquet.read_table(path))


def delta_type(t):
    import pyarrow.types as pt

    if pt.is_struct(t):
        return {"type": "struct", "fields": [delta_field(f) for f in t]}
    if pt.is_map(t):
        return {"type": "map", "keyType": "string", "valueType": "string", "valueContainsNull": True}
    if pt.is_list(t):
        return {"type": "array", "elementType": "string", "containsNull": True}
    names = {"int64": "long", "int32": "integer", "bool": "boolean"}
    return names.get(str(t), str(t))


def delta_field(f):
    return {"name": f.name, "type": delta_type(f.type), "nullable": True, "metadata": {}}


def delta_rs(path):
    """The one file of a Delta table."""
    import pyarrow
    import pyarrow.parquet
    from deltalake import DeltaTable, QueryBuilder

    schema = {"type": "struct", "fields": [delta_field(f) for f in pyarrow.parquet.read_schema(path)]}
    meta = {"id": "t", "format": {"provider": "parquet", "options": {}}, "partitionColumns": []}
    meta |= {"schemaString": json.dumps(schema), "configuration": {}}
    size = path.stat().st_size
    add = {"path": "f.parquet", "partitionValues": {}, "size": size, "modificationTime": 0, "dataChange": True}
    log = [{"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}, {"metaData": meta}, {"add": add}]
    with tempfile.TemporaryDirectory() as d:
        d = pathlib.Path(d)
        shutil.copy(path, d / "f.parquet")
        (d / "_delta_log").mkdir()
        (d / "_delta_log" / f"{0:020}.json").write_text("\n".join(map(json.dumps, log)))
        q = QueryBuilder().register("t", DeltaTable(str(d))).execute("select * from t")
        names, types, rows = rows_of(pyarrow.table(q.read_all()))
        # (read by several threads, in no order)
        return names, types, sorted(rows, key=repr)


def spark(path):
    from pyspark.sql import SparkSession

    s = SparkSession.builder.master("local[2]").config("spark.ui.enabled", "false").getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    d = s.read.parquet(str(path))
    rows = d.collect()
    hold_filters(d.columns, rows, lambda f: d.filter(f).count())
    return d.columns, [f.dataType.simpleString() for f in d.schema], rows


def same(a, b):
    """(a NaN is itself)"""
    if isinstance(a, float) and isinstance(b, float) and math.isnan(a):
        return math.isnan(b)
    if isinstance(a, (list, tuple)) and isinstance(b, (list, tuple)):
        return len(a) == len(b) and all(map(same, a, b))
    return a == b


ENGINES = {"duckdb": duckdb, "pyarrow": pyarrow, "delta-rs": delta_rs, "spark": spark}

files = sorted(pathlib.Path(sys.argv[1]).glob("*.ours.parquet"))
assert files, "no files to read"
for engine in sys.argv[2:]:
    for ours in files:
        library = ours.with_name(ours.name.replace(".ours.", ".library."))
        got, want = ENGINES[engine](ours), ENGINES[engine](library)
        assert got[:2] == want[:2], f"{engine}, {ours.name}: {got[:2]}, the library's {want[:2]}"
        assert len(got[2]) == len(want[2]) > 0, f"{engine}, {ours.name}: {len(got[2])} rows"
        for n, (a, b) in enumerate(zip(got[2], want[2])):
            assert same(tuple(a), tuple(b)), f"{engine}, {ours.name}, row {n}: {a}, the library's {b}"
        print(f"{engine}: {ours.name}: {len(got[2])} rows, as the library's")
