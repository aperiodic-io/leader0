# Repair traffic and cost

## Stable placement

Each of 8, 16 and 32 local nodes wrote one three-copy stream after a warm-up
repair. A second repair asked every peer once. The intermediate build already
filtered inventory but still asked for every list. The keyed build made the
following calls across the cluster.

| Nodes | Inventory calls, both builds | Placement calls before | Placement calls after | Frontiers after | Discarded after |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 56 | 56 | 0 | 16 | 0 |
| 16 | 240 | 240 | 0 | 32 | 0 |
| 32 | 992 | 992 | 0 | 64 | 0 |

In a separate eight-node run, odd-numbered nodes ran the baseline
build. The four upgraded nodes made 28 inventory calls and 16 full-list
requests, one for each old peer per upgraded node. All eight repairs succeeded.
Only upgraded nodes expose these counters.

## Timing

Use a release build on one Linux host. The baseline is main at `389606e`.
The intermediate build contains the initial per-record filter. The final
build checks placement per distinct log and uses the keyed reply. Each
measurement starts 32 fresh processes on loopback with sync before ack.
Four concurrent CLI workers each handle one node at a time, appending
300 single-event batches per node with three copies. Throughput includes
CLI startup. The p99 is the upper edge of the histogram bucket containing
the 99th percentile of successful server-side appends.

In controlled runs, a warm-up pass precedes the writes. We measure the CPU
time of all node processes during a forced repair round after the writes.
The separate scheduled runs enable one-second repair during ingestion.
Their ingestion CPU includes all node work during the writes. CPU seconds
come from user and system ticks in `/proc`, so short intervals have coarse
resolution. A final forced repair follows both workloads.

Medians and ranges across three trials per cell, rotating the order of the
three builds between trials. [Raw runs](repair-timing.jsonl).

| Schedule | Build | Events/s | Ingest CPU s | Append p99 upper bound ms | Forced repair CPU s |
| --- | --- | ---: | ---: | ---: | ---: |
| controlled | base | 2443 (2319–2639) | 11.1 (10.52–11.61) | 5 (2.5–5) | 0.54 (0.43–0.59) |
| controlled | stage | 2627 (2211–2671) | 10.52 (10.04–12.2) | 2.5 (2.5–5) | 1.47 (1.46–1.53) |
| controlled | final | 2695 (2472–2794) | 10.33 (10.08–10.95) | 2.5 (2.5–5) | 0.4 (0.31–0.48) |
| scheduled | base | 2565 (2508–2567) | 11.86 (11.83–12.2) | 5 (2.5–5) | 0.56 (0.51–0.69) |
| scheduled | stage | 2341 (2171–2366) | 13.88 (13.57–14.35) | 5 (5–5) | 0.45 (0.38–0.58) |
| scheduled | final | 2429 (2365–2531) | 12.07 (11.52–12.11) | 5 (2.5–5) | 0.24 (0.19–0.34) |

Median CPU time for controlled repair fell from 0.54 to 0.40 seconds (26%).
The intermediate filter repeated placement work for records of the same
excluded log. The final implementation filters once per log on each page.
During scheduled repair, median throughput fell from 2,565 to 2,429 events/s
(5.3%) and median ingest CPU increased from 11.86 to 12.07 seconds. The
median p99 bucket stayed at 5 ms, which cannot resolve a 5% change in
latency. Repeat on dedicated hosts before drawing a rollout conclusion.

An earlier set of runs overlapped with the formal suite. Baseline throughput
ranged from 427 to 2,426 events/s in the controlled case. The table uses
a separate rerun after the suite completed. The machine is shared, so the
runs cannot establish a latency or throughput guarantee.

## Higher stream counts

[Six scheduled runs](repair-streams.jsonl) used a separate load generator.
It primed one event per stream, then wrote for ten seconds with 32 producers
and waited for two further repair passes on each node. A run had 8, 16 or
32 nodes and 1,000 or 10,000 input streams per node before replication.
Each run had zero discarded frontiers and zero separate Placement calls.
At 320,000 streams, repair processed 770,180 frontiers. These are counts
across a varying number of passes. Filtering still reads each peer's index.

## Reproduce the local comparison

Build each revision in its own checkout. Pass each binary to the same script.

```sh
cargo build --locked --release -p leader0-cluster --bin leader0-node
python3 scripts/repair-counts.py target/release/leader0-node 8 16 32 --events 1
python3 scripts/repair-counts.py target/release/leader0-node 32
python3 scripts/repair-counts.py target/release/leader0-node 32 --scheduled
python3 scripts/repair-counts.py target/release/leader0-node 8 --events 10 --old-binary /path/to/old/leader0-node
```

The [offline placement study](placement-groups.md) compares alternatives
to flat rendezvous. These runs keep the existing placement policy.
