"""Run with python3 summary.py < samples.csv."""
import csv
import statistics
import sys
from collections import defaultdict

samples = defaultdict(list)
reader = csv.reader(sys.stdin)
groups = next(reader)[0] == "groups"
for row in reader:
    if groups:
        count, rss, rpc, heartbeat, p50, p99, failover = map(float, row)
        assert heartbeat == 50
        samples["groups", int(count)].append(
            (rss / 2**20, rpc, p50 / 1000, p99 / 1000, failover)
        )
    else:
        kind, count, rss, ns = row
        n = int(count)
        samples[kind, n].append((int(rss) / n, int(ns) / n / 1000))

for key, rows in samples.items():
    assert len(rows) == 3
    print(*key, "MiB, RPC/s, p50 us, p99 us, failover ms" if groups else "bytes, microseconds")
    for values in zip(*rows):
        print(f"{statistics.median(values):.3f} ({min(values):.3f}–{max(values):.3f})")
