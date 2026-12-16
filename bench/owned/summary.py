"""Run with python3 summary.py < samples.csv."""
import csv
import statistics
import sys
from collections import defaultdict

samples = defaultdict(list)
for kind, count, rss, ns in list(csv.reader(sys.stdin))[1:]:
    n = int(count)
    samples[kind, n].append((int(rss) / n, int(ns) / n / 1000))

for key, rows in samples.items():
    assert len(rows) == 3
    print(*key, "bytes, microseconds")
    for values in zip(*rows):
        print(f"{statistics.median(values):.3f} ({min(values):.3f}–{max(values):.3f})")
