# The Kafka listener: client checks and producer throughput

2026-12-15 · `leader0-kafka` (crates/kafka) and Core's `leader0-node`, against
[darkfiber#954](https://github.com/aperiodic-io/darkfiber/pull/954) at `bd8ae6f8`, where the
listener was the gateway's Kafka door ·
[what it serves and refuses](../docs/KAFKA-COMPATIBILITY.md) · [all trials](kafka.csv)

**The client checks #954 reported pass against Core's node. The producer runs at 109k
records/s without idempotence and 98k with it on this host, 1.45x and 1.40x #954's own build
on the same host and disk. This host's disk syncs in 0.15 ms, so neither number is comparable
with #954's 17.7k and 18.6k records/s, which were measured where a sync took milliseconds.**

## The client checks

confluent-kafka-python 2.16.2 (librdkafka 2.16.0), `bench/kafka/run.sh smoke groups`: one
Core node (release, `leader0-node init --nodes 1`, 16 MiB segments, its defaults otherwise)
on an empty directory, and the listener in front of it on loopback.

- **The librdkafka smoke** (`smoke.py`): SASL/PLAIN, explicit partition 0, acks all, zstd,
  idempotence off. Ten deliveries at offsets 0-9. A fetch kept every key, value and the
  duplicate headers. A standalone commit of 10 read back as 10. The admin calls the
  listener refuses were told 40 (topic settings), 73 (deletion) and 38 (three replicas).
- **The three-consumer group smoke** (`groups.py`): three partitions written with
  idempotence, then a group of one member (`[[0, 1, 2]]`), three (`[[0], [2], [1]]`) and two
  (`[[0, 1], [2]]`), committing as it reads and replaying nothing it committed.
- **The idempotent retry** is an acceptance scenario now, against three Core nodes
  (`features/kafka.feature`: the retry after the listener's restart keeps its offset, a
  conflicting retry and a gap are refused with 45). All 20 Kafka scenarios passed, 133 steps.

## Producer throughput

`bench/kafka/producer.py`, as #954 measured it: each trial a new single-partition topic, one
producer, acks all, 5 ms linger, serial flushes of 64 uncompressed 256-byte values, every
delivery offset checked; ten warm-up flushes, then 100 measured, enqueue and delivery
callbacks included; p99 the 99th sorted sample. Six trials a run, idempotence off, on, on,
off, off, on.

Both builds on this host, in turn, each on an empty directory on the same disk, two rounds,
each run started with a one-minute load average under 0.4. #954's build is its own
`kafka_poc` example (a Community node and the gateway in one process, one copy, 16 MiB
segments); this one is the listener's process beside a Core node's.

| Build | Idempotence | Median records/s | Median p50 ms | Median p99 ms | Worst p99 ms |
|---|---|---:|---:|---:|---:|
| darkfiber#954 `bd8ae6f8` | off | 75,184 | 0.78 | 1.48 | 32.85 |
| darkfiber#954 `bd8ae6f8` | on | 69,886 | 0.80 | 2.71 | 34.22 |
| leader0-kafka | off | 109,218 | 0.58 | 0.84 | 0.89 |
| leader0-kafka | on | 97,624 | 0.63 | 0.84 | 5.34 |

#954 reported a median of 17,711 records/s with idempotence off and 18,603 with it, p99 up to
10 ms, on a quiet shared 16-vCPU host whose QEMU disk took about 5 ms a synchronous write. Here
`fdatasync` of 4 KiB took 0.15 ms at p50 and 1.4 ms at p99 (an ext4 volume mounted
`nobarrier`: a sync does not wait for the device's cache), on a 4-vCPU VM. The flushes here are
bound by the processes, not the disk, which is why both builds run four to six times as fast
as #954's numbers, and why those numbers cannot be compared with these. The comparison that
holds is the paired one above.

What the paired run shows, and does not:

- The listener in its own process beside Core's node delivered about 1.45x #954's build
  without idempotence and 1.40x with it, and its p99 stayed under 1 ms but for one trial. Both
  builds encode, validate and append the same way (the codec, the envelope and the owned
  append are #954's); what differs is the process layout (a separate listener and node
  against one process) and the node (Core's `leader0-node` with its defaults against the
  Community node `NodeConfig::single` gives). Which of these the difference comes from was
  not measured.
- #954's build had three trials of the twelve at 23-30k records/s, each with a p99 of
  33-34 ms; this one had none. With four vCPUs and one process doing everything, a stall in
  one of them shows in every flush that waits behind it. Not investigated.
- Idempotence costs 5-10% in both builds here (a SHA-256 of each batch and 51 bytes more in
  its first record), within the noise of six trials.
- Six trials a setting, on a 4-vCPU VM with nothing else running: not a capacity figure. It
  says nothing of a real network, TLS, several producers or partitions, three nodes, a cold
  claim's replay or a slow disk.

## Reproducing

```sh
python3 -m venv v && v/bin/pip install confluent-kafka==2.16.2
PATH=$PWD/v/bin:$PATH bench/kafka/run.sh smoke groups producer
```

`run.sh` builds both binaries in release, starts one node on an empty directory under
`DATA_DIR` (default: TMPDIR) and the listener on 127.0.0.1:9092, and runs each check named.
For #954's side, its `kafka_poc` example at `bd8ae6f8` (`cargo build --release -p
leader0-gateway --example kafka_poc` in darkfiber, then `kafka_poc <empty dir> 127.0.0.1:9092`)
and the same `producer.py`.
