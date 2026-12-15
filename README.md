# leader0

**The leaderless message broker for market data.** Your feed handlers append ticks, your
strategies and archivers read them, and nothing changes under either of them when a node dies.

- **Any node takes any write.** There's no partition leader to elect, so a dead node never stalls
  a burst. The client sends the same bytes to another node.
- **An ack means it's on disk twice.** An append is acknowledged once 2 of its 3 nodes, in
  different failure domains, have fsynced it.
- **Duplicates are dropped at ingest.** Run an A and a B feed handler on the same feed, give each
  tick its exchange id, and leader0 keeps one copy.
- **A cursor works on every node.** Commit, crash, reconnect anywhere, carry on.
- **No partitions.** Each writer has its own ordered log, and streams are cheap: one per symbol
  is fine.

[Docs](https://leader0.com/docs/) · [Quickstart](https://leader0.com/docs/quickstart) ·
[Benchmarks](https://leader0.com/docs/benchmarks) · [Is it a good fit?](https://leader0.com/docs/fit)

## Install

Each release ([CHANGELOG.md](CHANGELOG.md), [releases](https://github.com/aperiodic-io/leader0/releases))
publishes the node and every SDK at one version:

| What | Where |
|---|---|
| The node, Core (the cluster) | `docker run ghcr.io/aperiodic-io/leader0:0.9.0 --help` (linux/amd64, linux/arm64) |
| The node, Community (one node) | `docker run ghcr.io/aperiodic-io/leader0-community:0.9.0 --help` |
| Both binaries, Linux x86_64 and aarch64 | `leader0-0.9.0-<arch>-unknown-linux-gnu.tar.gz` on the GitHub release, with `SHA256SUMS` |
| Rust | `cargo add leader0-client` |
| Go | `go get github.com/aperiodic-io/leader0/clients/go@v0.9.0` |
| TypeScript (Node.js, Bun) | from source, [`clients/typescript`](clients/typescript/README.md) (`@aperiodic-io/leader0-client`; on npm in a later release) |
| Python | `pip install leader0-client` |
| C, C++ | `leader0-client-c-0.9.0.tar.gz`, `leader0-client-cpp-0.9.0.tar.gz` on the GitHub release (CMake; pkg-config `leader0-client`, `leader0-client++`) |

## Try it (about ten minutes)

You need Linux, [rustup](https://rustup.rs) and `jq`. The SDKs build anywhere; the node is
Linux-only.

```sh
git clone https://github.com/aperiodic-io/leader0 && cd leader0
cargo build --release -p leader0-cluster --bin leader0-node

# Three nodes on ports 7000-7002, with deduplication on (it's off by default).
./target/release/leader0-node init --nodes 3 --dir ./cluster --segment-mb 64
for i in 0 1 2; do
  jq '.dedup_window_ms = 300000' cluster/node-$i.json > tmp.json
  cat tmp.json > cluster/node-$i.json && rm tmp.json   # keeps the file's 0600 mode: it holds the token
  ./target/release/leader0-node serve --config cluster/node-$i.json &
done

./target/release/leader0-node demo --cluster cluster/cluster.json --count 3
```

```text
seq 0 -> node 0 copies 2 nodes 0b11
seq 1 -> node 0 copies 2 nodes 0b11
seq 2 -> node 0 copies 2 nodes 0b101
```

Each line is an ack: the batch went to node 0 and was acknowledged once 2 copies were on disk
(`0b101` means nodes 0 and 2). Now kill node 0 (`kill %1`) and keep writing through node 1:

```sh
./target/release/leader0-node demo --cluster cluster/cluster.json --count 3 --node 1
```

No election to wait for. Start node 0 again and its log says `repair pulled missing batches`: it
caught up from its peers by itself.

## From code

Two collectors, one copy of every trade. The token is in `cluster/cluster.json`.

```rust
// leader0-client = "0.9"
use leader0_client::{Client, Start};

let client = Client::connect(&["tcp://127.0.0.1:7000", "tcp://127.0.0.1:7001"], token)?;

let mut a = client.producer("binance.btcusdt.trades", "collector-a");
let mut b = client.producer("binance.btcusdt.trades", "collector-b");
a.send(time_us, b"trade-1002", payload); // (event time, dedup id, payload)
b.send(time_us, b"trade-1002", payload); // same trade from the B side: dropped
a.sync().await?; // durable on 2 of 3 nodes
b.sync().await?;

let start = Start::Committed { or: Box::new(Start::Beginning) };
let mut archiver = client.consumer("binance.btcusdt.trades", "archiver", start).await?;
let trades = archiver.poll(1 << 20).await?; // trade-1002, once
archiver.commit().await?; // resume here next time, on any node
```

Go works the same way: `go get github.com/aperiodic-io/leader0/clients/go` (Go 1.25+), and so does
TypeScript ([`clients/typescript`](clients/typescript/README.md), Node.js or Bun). See the
[Rust](https://leader0.com/docs/guides/rust) and [Go](https://leader0.com/docs/guides/go) guides.

## How it compares

On a modelled Binance futures spike, 3-node clusters on one host
([method, caveats and raw runs](https://leader0.com/docs/benchmarks)):

| | p99, real-time load | Saturation | Broker RAM |
|---|---:|---:|---:|
| leader0 | 9.75 ms | 1.37M msg/s | 0.7 GiB |
| Apache Iggy | 12.3 ms | 1.05M msg/s (lost messages) | 3.6 GiB |
| Redpanda | 19.5 ms | 926k msg/s | 5.5 GiB |
| Apache Kafka | 34.2 ms | 1.03M msg/s | 2.9 GiB |

The benchmark ran leader0 with write caching (ack on 2 of 3 nodes, fsync within 100 ms), as
Redpanda's write caching does. The default, fsync before every ack, is slower. Killing a node
mid-run costs seconds of publish latency (p99 2.3 s over the run), with nothing lost.

**What leader0 doesn't do:** one total order across many producers (each writer's order is
exact), the Kafka protocol, or cross-stream transactions. See
[Is leader0 a good fit?](https://leader0.com/docs/fit).

## What's in this repository

| Path | What |
|---|---|
| `crates/cluster` | The clustered node, `leader0-node`: replication, repair, placement, moves and the control plane |
| `crates/node` | Streams, dedup and retention, and the single-node build `leader0-node-community` |
| `crates/storage` | The segment log: group commit, indexes, recovery |
| `crates/wire` | The wire protocol, framing and transport |
| `crates/kafka` | An experimental Kafka listener, `leader0-kafka`, off unless you run it ([what it serves and refuses](docs/KAFKA-COMPATIBILITY.md)) |
| `crates/models` | The protocol models and their checker: every protocol is modelled here before it is built |
| `clients/` | The [Rust](clients/rust/README.md), [Go](clients/go/README.md), [C](clients/c/README.md), [C++](clients/cpp/README.md), [TypeScript](clients/typescript/README.md) and [Python](clients/python/README.md) SDKs |
| `fuzz/` | Fuzz targets for the decoders |

Deep dives: [architecture and guarantees](docs/ARCHITECTURE.md), [memory](docs/MEMORY.md), and
[what's verified and how](spec/README.md): property and model tests, Kani proofs of the decoders,
fuzzing, and which checks run in the main repository only.

```sh
cargo test --workspace
```

## License and editions

This repository is Apache-2.0. You can run a replicated production cluster with it: replication,
repair, adding and replacing nodes, write caching, tiered streams and the off-site archive are all
here. The [Enterprise edition](https://leader0.com/docs/editions) adds multi-tenancy: tenants and
their keys, quotas, cluster-wide rates, usage metering, an audit stream, and an archive and restore
per tenant.

## Contributing

Leader0 is developed here, in the open: pull requests are welcome, signed off under the DCO
([CONTRIBUTING.md](CONTRIBUTING.md)). Please [open an issue](https://github.com/aperiodic-io/leader0/issues)
for bugs, questions and ideas first if a change is large. We read all of them.
