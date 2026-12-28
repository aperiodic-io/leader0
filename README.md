# leader0

**The open-source, leaderless message broker for durable, low-latency event streams.**

Any node accepts writes and serves reads. There is no partition leader to elect, so clients can
retry on another node when one fails. leader0 is built for market data, redundant collectors and
other workloads that need many ordered streams without giving up durable replication.

[![CI](https://github.com/aperiodic-io/leader0/actions/workflows/ci.yml/badge.svg)](https://github.com/aperiodic-io/leader0/actions/workflows/ci.yml)
[![Latest release](https://img.shields.io/github/v/release/aperiodic-io/leader0)](https://github.com/aperiodic-io/leader0/releases)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Documentation](https://img.shields.io/badge/docs-leader0.com-success)](https://leader0.com/docs/)

[Website](https://leader0.com/) · [Documentation](https://leader0.com/docs/) ·
[Quickstart](https://leader0.com/docs/quickstart) · [Architecture](docs/ARCHITECTURE.md) ·
[Benchmarks](https://leader0.com/docs/benchmarks) · [Releases](https://github.com/aperiodic-io/leader0/releases)

## Why leader0?

- **Writes continue through node failure.** Any node can accept any write; a client retries the same
  bytes on another node instead of waiting for a leader election.
- **An acknowledgement is durable.** With the default configuration and three-way replication, an
  append is acknowledged after two nodes in different failure domains have fsynced it.
- **Retries and redundant producers do not create duplicate work.** Batch retries are idempotent.
  Optional event-ID deduplication lets A/B feed handlers publish the same event while readers see
  one copy within the configured window.
- **Consumers resume on any node.** Commit a cursor, reconnect to another node and continue.
- **Streams are cheap; partitions are unnecessary.** Each writer has its own ordered log. One
  stream per symbol, session or tenant is normal, and idle streams release their memory.
- **Hot data and history use the same system.** Recent events stay on local disks; selected streams
  can tier to object storage or export deduplicated Parquet in a Delta table for DuckDB, Spark,
  Trino and DataFusion.

leader0 is self-hosted, Apache-2.0 licensed and runs as a single Linux binary. It also includes
live scaling, automatic peer repair, retention, compaction, TLS, Prometheus metrics, backups and
graceful drains. See the [guarantee documentation](https://leader0.com/docs/reference/guarantees)
for the exact contract and its limits.

**Not built yet** in the cell engine ([docs/proposals/cell.md](docs/proposals/cell.md#not-built-yet)):
compacted streams (postponed), write caching, a cap on writer logs, `copy` into it, a one-node file
backup, fair group filling between prefixes, `delete_within_ms`, a key for each node, tiered streams,
an upload limit and separate packs for the object store, idle streams leaving memory, `copy_ratio`,
and some metrics. A panicking request does not fail alone: one bad request can take the node down.
Their acceptance scenarios are removed, and they come back with the features.

## Quickstart: a three-node Docker cluster

You will start a real cluster from the published container image, write and read events, kill a
node, and watch the cluster repair itself.

**Prerequisites:** a Linux host with Docker Engine and `jq`. The node runs on Linux; the SDKs also
build on other platforms. On macOS or Windows, use a Linux VM. The commands below use Docker's
host networking so the three local nodes can reach one another on ports 7000–7002.

### 1. Pull the node image and create the cluster configs

```sh
docker pull ghcr.io/aperiodic-io/leader0:0.9.0
mkdir -p cluster

docker run --rm --user "$(id -u):$(id -g)" \
  -v "$PWD/cluster:/data/cluster" \
  ghcr.io/aperiodic-io/leader0:0.9.0 \
  init --nodes 3 --dir /data/cluster --segment-mb 64

# Event-ID deduplication is opt-in. This sets a five-minute window on every node.
for i in 0 1 2; do
  jq '.dedup_window_ms = 300000' cluster/node-$i.json > tmp.json &&
    cat tmp.json > cluster/node-$i.json && rm tmp.json
done
```

`cluster/cluster.json` contains the node addresses and client token. Writing through `cat`, rather
than moving a replacement file, preserves each node config's owner-only permissions because it
also contains a token.

### 2. Start the three nodes

```sh
for i in 0 1 2; do
  docker run -d --name leader0-node-$i --network host \
    --user "$(id -u):$(id -g)" \
    -v "$PWD/cluster:/data/cluster" \
    ghcr.io/aperiodic-io/leader0:0.9.0 \
    serve --config /data/cluster/node-$i.json
done
```

### 3. Write and read events

```sh
docker run --rm --network host --user "$(id -u):$(id -g)" \
  -v "$PWD/cluster:/data/cluster" \
  ghcr.io/aperiodic-io/leader0:0.9.0 \
  demo --cluster /data/cluster/cluster.json --count 5

docker run --rm --network host --user "$(id -u):$(id -g)" \
  -v "$PWD/cluster:/data/cluster" \
  ghcr.io/aperiodic-io/leader0:0.9.0 \
  read --cluster /data/cluster/cluster.json --limit 10
```

A demo acknowledgement looks like this:

```text
seq 0 -> node 0 copies 2 nodes [0, 1]
```

`copies 2` means two copies are durable. In this example, nodes 0 and 1 hold them; another run
may say `nodes [0, 2]`. The third copy follows in the background.

### 4. Kill a node and keep writing

Stop node 0, then write through node 1:

```sh
docker stop leader0-node-0

docker run --rm --network host --user "$(id -u):$(id -g)" \
  -v "$PWD/cluster:/data/cluster" \
  ghcr.io/aperiodic-io/leader0:0.9.0 \
  demo --cluster /data/cluster/cluster.json --count 3 --node 1 \
  --writer demo-writer-after-failover
```

There is no election to wait for. Restart node 0 and watch it repair automatically:

```sh
docker start leader0-node-0
docker logs -f leader0-node-0
```

Its log includes `repair pulled missing batches`; press Ctrl-C to stop following the logs. Read
from the repaired node to see all eight events:

```sh
docker run --rm --network host --user "$(id -u):$(id -g)" \
  -v "$PWD/cluster:/data/cluster" \
  ghcr.io/aperiodic-io/leader0:0.9.0 \
  read --cluster /data/cluster/cluster.json --node 0 --limit 100
```

Stop and remove the three node containers when you are finished:

```sh
docker rm -f leader0-node-0 leader0-node-1 leader0-node-2
```

For a guided walkthrough with expected output, see the [full quickstart](https://leader0.com/docs/quickstart).

## Write your first application

With the Docker cluster still running, create a separate Rust application and add the client and
Tokio:

```sh
cargo new leader0-example
cd leader0-example
cargo add leader0-client@0.9
cargo add tokio --features full
```

Put the following in `src/main.rs`, replacing `YOUR-TOKEN` with the `token` from the quickstart's
`cluster/cluster.json`. Two collectors publish an overlapping trade; the consumer sees
`trade-1002` once when deduplication is enabled.

```rust
use leader0_client::{Client, Start};

#[tokio::main]
async fn main() -> leader0_client::Result<()> {
    let nodes = ["tcp://127.0.0.1:7000", "tcp://127.0.0.1:7001"];
    let client = Client::connect(&nodes, "YOUR-TOKEN")?;

    // Each running producer needs its own writer name.
    let mut a = client.producer("nasdaq.aapl.trades", "collector-a");
    let mut b = client.producer("nasdaq.aapl.trades", "collector-b");

    // send(event time in microseconds, deduplication ID, payload)
    a.send(now_us(), b"trade-1002", br#"{"px":227.16,"qty":300}"#);
    b.send(now_us(), b"trade-1002", br#"{"px":227.16,"qty":300}"#);
    a.sync().await?;
    b.sync().await?;

    // Resume this group's committed position, or begin from the first event.
    let start = Start::Committed {
        or: Box::new(Start::Beginning),
    };
    let mut consumer = client
        .consumer("nasdaq.aapl.trades", "archiver", start)
        .await?;
    for event in consumer.poll(1 << 20).await? {
        println!("{}", String::from_utf8_lossy(&event.payload));
    }
    consumer.commit().await?;
    Ok(())
}

fn now_us() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as u64
}
```

Prefer another language? The [Go](https://leader0.com/docs/guides/go),
[Python](clients/python/README.md), [TypeScript](clients/typescript/README.md),
[C](clients/c/README.md) and [C++](clients/cpp/README.md) clients are in this repository.

## Install

Every [release](https://github.com/aperiodic-io/leader0/releases) publishes the node and SDKs at
one version. See [CHANGELOG.md](CHANGELOG.md) for release notes.

| Component | Install or download |
| --- | --- |
| Clustered node (Core), Docker | `docker run ghcr.io/aperiodic-io/leader0:0.9.0 --help` |
| One node, Docker | The quickstart above with `init --nodes 1`, and only `leader0-node-0` started |
| Linux binaries, x86_64 and aarch64 | `leader0-0.9.0-<arch>-unknown-linux-gnu.tar.gz` and `SHA256SUMS` on the GitHub release |
| Rust | `cargo add leader0-client@0.9` |
| Go 1.25+ | `go get github.com/aperiodic-io/leader0/clients/go@v0.9.0` |
| Python | `pip install leader0-client` |
| TypeScript, Node.js and Bun | Build from [`clients/typescript`](clients/typescript/README.md); npm publication is planned for a later release |
| C and C++ | `leader0-client-c-0.9.0.tar.gz` and `leader0-client-cpp-0.9.0.tar.gz` on the GitHub release; CMake and pkg-config supported |

The container image supports `linux/amd64` and `linux/arm64`. From 0.10.0, nodes and
clients work only with those of the same release line: move both together.

## How it works

1. A producer sends a numbered batch to **any node**.
2. That node stores the batch and replicates it to the stream's other nodes.
3. The default acknowledgement waits until the required copies are fsynced in distinct failure
   domains. A byte-identical retry has the same batch identity and is stored once.
4. Peers continuously repair missing batches. A node that restarts, even with an empty data
   directory, catches up without a manual restore.
5. Consumers read from any node and replicate their committed cursors like other cluster data.

Each writer's events have an exact order. Across writers, readers merge event-time ordered logs;
leader0 does **not** provide one global order across producers. Read
[Architecture](docs/ARCHITECTURE.md), [durability](https://leader0.com/docs/concepts/durability),
[ordering](https://leader0.com/docs/concepts/ordering) and
[guarantees and limits](https://leader0.com/docs/reference/guarantees) before relying on the
semantics in production.

## Benchmarks

On a modelled Binance futures spike, with three-node clusters on one host:

| Broker | p99, real-time load | Saturation | Peak broker RAM |
| --- | ---: | ---: | ---: |
| **leader0** | **9.75 ms** | **1.37M msg/s** | **0.7 GiB** |
| Apache Iggy | 12.3 ms | 1.05M msg/s (lost messages) | 3.6 GiB |
| Redpanda | 19.5 ms | 926k msg/s | 5.5 GiB |
| Apache Kafka | 34.2 ms | 1.03M msg/s | 2.9 GiB |

This run enabled leader0 write caching: acknowledgement after writes on two of three nodes, with
fsync within 100 ms, comparable to Redpanda's write caching. The safer default,
`flush_delay_ms: 0`, fsyncs before every acknowledgement and is slower. Killing a node during the
run increased publish latency (p99 2.3 s over the run) without losing acknowledged messages.

Benchmarks are workload-dependent. See the [methodology, all systems, caveats and raw runs](https://leader0.com/docs/benchmarks),
or reproduce them with the [public benchmark suite](https://github.com/aperiodic-io/market-message-broker-benchmarks).

## Is leader0 a good fit?

| A strong fit when you need… | Consider something else when you need… |
| --- | --- |
| Durable market-data capture and replay | One total order across many producers |
| Redundant collectors with event deduplication | Single-digit-microsecond intra-host messaging |
| Writes that continue without leader election | Full Kafka protocol and ecosystem compatibility |
| Many independent, per-writer ordered streams | Atomic transactions across streams |
| Self-hosted infrastructure with one Linux binary | A managed cloud service, or a macOS/Windows server |

An experimental Kafka listener is included for evaluation, not full Kafka ecosystem compatibility;
see [what it serves and refuses](docs/KAFKA-COMPATIBILITY.md). The detailed
[fit guide](https://leader0.com/docs/fit) explains these trade-offs and the operational limits.

## Documentation and project layout

Start with the [documentation home](https://leader0.com/docs/), then choose a path:

- **Run agent sessions:** [quickstart of the HTTP door](docs/QUICKSTART.md),
  [sessions on one node](docs/SESSION-LOG.md), [owned streams and forks](docs/FORKS.md),
  [Durable Streams](docs/DURABLE-STREAMS.md), the
  [model providers' proxy](docs/PROXY.md), [session digests](docs/DIGEST.md),
  [traces and logs over OTLP](docs/OTLP.md), [querying traces](docs/QUERY-TRACES.md), the
  [trace router](docs/TRACE-ROUTER.md), a [Claude Agent SDK session store](docs/CLAUDE-AGENT-SDK.md)
  and a [LangGraph checkpointer](docs/LANGGRAPH.md).
- **Build an application:** [Rust](https://leader0.com/docs/guides/rust),
  [Go](https://leader0.com/docs/guides/go), or the other [client guides](clients/).
- **Operate a cluster:** [configuration and deployment](https://leader0.com/docs/operate/cluster),
  [TLS and tokens](https://leader0.com/docs/operate/security),
  [monitoring](https://leader0.com/docs/operate/monitoring), and
  [backup and restore](https://leader0.com/docs/operate/backups).
- **Understand the system:** [architecture](docs/ARCHITECTURE.md),
  [memory model](docs/MEMORY.md), and [guarantees](https://leader0.com/docs/reference/guarantees).
- **Audit the engineering:** [verification record](spec/README.md) covering model checking,
  property tests, Kani proofs, fuzzing, real-process scenarios and their bounds.

| Path | Contents |
| --- | --- |
| `crates/cluster` | Clustered node: replication, repair, placement, moves, control plane and archive |
| `crates/node` | Streams, deduplication, retention and the single-node binary |
| `crates/storage` | Segment log, group commit, indexes and crash recovery |
| `crates/wire` | Wire protocol, RPC framing and transport, and what a server of the protocol checks |
| `crates/kafka` | Experimental Kafka listener |
| `crates/wire-agents`, `crates/node-agents` | Agent sessions: context extents, forks and the traces export, as an addon to the node |
| `crates/gateway`, `crates/gateway-community` | The gateway: streams over HTTP, and its binary `leader0-gateway-community` |
| `crates/otlp`, `crates/proxy`, `crates/durable`, `crates/agents` | What the gateway serves above streams: OTLP/HTTP, the model providers' proxy, Durable Streams, MCP and A2A |
| `crates/router` | Agent trace router: spans delivered to OTLP/HTTP destinations |
| `crates/cli` | `leader0`: the HTTP door from a shell |
| `crates/models` | Protocol models and model checker ([how we check them](spec/MODELS.md)) |
| `clients/` | Rust, Go, Python, TypeScript, C and C++ SDKs, the Rust SDK's agent features and the trace codec |
| `fuzz/`, `jepsen/` | Decoder fuzz targets and the Jepsen suite |

Run the Rust test suite with:

```sh
cargo test --workspace
```

## Contributing, support and security

Contributions are welcome. [Open an issue](https://github.com/aperiodic-io/leader0/issues) for a
bug, question or proposal—especially before a large change. Pull requests follow the test-first,
formal-verification and DCO sign-off requirements in [CONTRIBUTING.md](CONTRIBUTING.md) and
[AGENTS.md](AGENTS.md).

Please report vulnerabilities privately using GitHub's **Security → Report a vulnerability** flow,
not a public issue. See [SECURITY.md](SECURITY.md) for scope and response expectations.

## License

leader0 is open source under [Apache License 2.0](LICENSE). The repository includes the replicated
production cluster: replication, repair, node changes, write caching, tiered streams and the
off-site archive.
