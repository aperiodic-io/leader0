"""Measure isolated release binaries on the append-only Gate 5 fixtures."""
import json
import re
import statistics
import subprocess
import sys
import tempfile
from pathlib import Path

import duckdb

root = Path(sys.argv[1]).resolve()
binaries = {name: Path(sys.argv[2]).resolve() / name for name in ("native", "kernel", "rs")}
iterations = 12  # the first sample races two writers
db = duckdb.connect()
db.execute("SET threads=4")


def invoke(binary, *args):
    return subprocess.run(
        ["/usr/bin/time", "-f", "peak_kib=%M", binary, *map(str, args)],
        capture_output=True, text=True, timeout=180,
    )


def measure(logs, work):
    source = root / str(logs) / "delta"
    tags = {}
    marks = {}
    for path in sorted((source / "_delta_log").glob("*.json")):
        for line in path.read_text().splitlines():
            action = json.loads(line)
            if "add" in action:
                add = action["add"]
                tags[add["path"]] = add["tags"]
            if "txn" in action:
                txn = action["txn"]
                marks[txn["appId"]] = txn["version"]
    for name, binary in binaries.items():
        dest = work / name
        proc = invoke(binary, source, logs, dest, iterations)
        if proc.returncode:
            raise RuntimeError(proc.stdout + proc.stderr)
        samples = [list(map(float, row)) for row in re.findall(
            r"^\d+ publish=([\d.]+) open=([\d.]+) recover=([\d.]+) lookup=([\d.]+) checkpoint=([\d.]+)",
            proc.stdout, re.M)]
        assert len(samples) == iterations
        medians = [statistics.median(column) for column in zip(*samples[1:])]
        print(logs, name, *medians, "race", samples[0][0], proc.stderr.strip(), flush=True)

        # Check the emitted log and checkpoint independently of both Rust readers.
        log = dest / "1" / "_delta_log"
        actions = [json.loads(line) for line in (log / f"{1:020}.json").read_text().splitlines()]
        assert {a["add"]["path"]: a["add"]["tags"] for a in actions if "add" in a} == tags
        assert {a["txn"]["appId"]: a["txn"]["version"] for a in actions if "txn" in a} == marks
        rows = db.execute("SELECT add.path, add.tags, txn.appId, txn.version FROM read_parquet(?)",
                          [str(log / "*.parquet")]).fetchall()
        assert {p: t for p, t, _, _ in rows if p} == tags
        assert {k: v for _, _, k, v in rows if k} == marks
        # No checkpoint here. Can the original reader resume after the
        # replacement continues an existing Delta history?
        original = invoke(binaries["native"], source, logs, dest / str(iterations), 0, "bulk")
        if original.returncode:
            assert "a commit cut short" in original.stderr, original.stderr
            print(name, "continued log to native: a commit cut short", flush=True)
        if logs == 5000:
            # Remove historical v0 in the scratch copy so replay needs the checkpoint.
            (log / f"{0:020}.json").unlink()
            for reader, exe in binaries.items():
                check = invoke(exe, source, logs, log.parent, 0, "bulk")
                if check.returncode:
                    assert "an add before the table's metaData" in check.stderr, check.stderr
                print(name, "checkpoint to", reader, check.stdout.strip() if not check.returncode
                      else check.stderr.strip(), flush=True)
            one = invoke(binary, source, logs, source, 0)
            if one.returncode:
                raise RuntimeError(one.stderr)
            print(name, "serial", one.stdout.strip(), flush=True)


print("logs engine publish_ms open_ms recover_ms lookup_ms checkpoint_ms")
for size in (1, 100, 1000, 5000):
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        measure(size, Path(tmp))
