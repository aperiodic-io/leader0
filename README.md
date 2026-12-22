# leader0

**The open-source durable event log for market data and agent sessions.**

Every append is fsynced before it is acknowledged, a writer's retries are stored once, readers
resume from any point, and history exports to Iceberg or Delta. leader0 runs as one Linux binary
and is built for market data, redundant collectors and other workloads that need many ordered
streams. Clustering (replication across nodes, failover, repair) is the Enterprise edition's.

[![CI](https://github.com/aperiodic-io/leader0/actions/workflows/ci.yml/badge.svg)](https://github.com/aperiodic-io/leader0/actions/workflows/ci.yml)
[![Latest release](https://img.shields.io/github/v/release/aperiodic-io/leader0)](https://github.com/aperiodic-io/leader0/releases)
[![License: Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Documentation](https://img.shields.io/badge/docs-leader0.com-success)](https://leader0.com/docs/)

[Website](https://leader0.com/) · [Documentation](https://leader0.com/docs/) ·
[Quickstart](https://leader0.com/docs/quickstart) · [Architecture](docs/ARCHITECTURE.md) ·
[Benchmarks](https://leader0.com/docs/benchmarks) · [Releases](https://github.com/aperiodic-io/leader0/releases)

## Why leader0?

- **An acknowledgement is durable.** An append is acknowledged after the node has fsynced it. A
  failed fsync stops the node rather than acknowledge what may be lost.
- **Retries and redundant producers do not create duplicate work.** Batch retries are idempotent.
  Optional event-ID deduplication lets A/B feed handlers publish the same event while readers see
  one copy within the configured window.
- **Consumers resume where they left off.** Commit a cursor, reconnect and continue, across a
  restart of the node.
- **Streams are cheap; partitions are unnecessary.** Each writer has its own ordered log. One
  stream per symbol, session or tenant is normal, and idle streams release their memory.
- **Hot data and history use the same system.** Recent events stay on the local disk; selected
  streams can tier to object storage or export deduplicated Parquet in Iceberg or Delta tables for
  DuckDB, Spark, Trino and DataFusion.

leader0 is self-hosted, Apache-2.0 licensed and runs as a single Linux binary. It also includes
retention, compaction, owned streams, TLS, scoped tokens, Prometheus metrics, backups and an
experimental Kafka listener. See the [guarantee documentation](https://leader0.com/docs/reference/guarantees)
for the exact contract and its limits.

## Quickstart: one node in Docker

You will start a node from the published container image, write and read events with the Python
SDK, restart the node and read them again.

**Prerequisites:** a Linux host with Docker Engine, `jq` and Python 3.10 or later. The node runs
on Linux; the SDKs also build on other platforms. On macOS or Windows, use a Linux VM.

### 1. Create the node's config and start it

```sh
mkdir -p node
docker run --rm --user "$(id -u):$(id -g)" -v "$PWD/node:/data/node" \
  ghcr.io/aperiodic-io/leader0:0.9.0 init --nodes 1 --dir /data/node --segment-mb 64

# Event-ID deduplication is opt-in. This sets a five-minute window.
jq '.dedup_window_ms = 300000' node/node-0.json > tmp.json && cat tmp.json > node/node-0.json && rm tmp.json

docker run -d --name leader0 --network host --user "$(id -u):$(id -g)" -v "$PWD/node:/data/node" \
  ghcr.io/aperiodic-io/leader0:0.9.0 serve --config /data/node/node-0.json
```

`node/cluster.json` holds the node's address and the client token. Writing through `cat`, rather
than moving a replacement file, keeps the config's owner-only permissions: it holds a token too.

### 2. Write and read events

```sh
python3 -m venv .venv && . .venv/bin/activate && pip install leader0-client
cat > quickstart.py <<'EOF'
import json, sys, time
from leader0_client import Start, sync

cluster = json.load(open("node/cluster.json"))
with sync.Client(cluster["nodes"], cluster["token"]) as c:
    if sys.argv[1:] == ["write"]:
        p = c.producer("quickstart", "writer-1")
        for i in range(5):
            p.send(int(time.time() * 1e6), f"event-{i}".encode(), f"hello {i}".encode())
        p.flush()  # send what is buffered
        p.sync()   # every event acknowledged: fsynced on the node
    r = c.consumer("quickstart", "reader", Start.BEGINNING)
    for e in r.poll(1 << 20):
        print(e.payload.decode())
EOF
python3 quickstart.py write
```

### 3. Restart the node and read again

```sh
docker restart leader0
python3 quickstart.py
```

The five acknowledged events are there after the restart. Remove the node when you are finished:

```sh
docker rm -f leader0
```

For a guided walkthrough with expected output, see the [full quickstart](https://leader0.com/docs/quickstart).

## Write your first application

With the node still running, create a separate Rust application and add the client and
Tokio:

```sh
cargo new leader0-example
cd leader0-example
cargo add leader0-client@0.9
cargo add tokio --features full
```

Put the following in `src/main.rs`, replacing `YOUR-TOKEN` with the `token` from the quickstart's
`node/cluster.json`. Two collectors publish an overlapping trade; the consumer sees
`trade-1002` once when deduplication is enabled.

```rust
use leader0_client::{Client, Start};

#[tokio::main]
async fn main() -> leader0_client::Result<()> {
    let nodes = ["tcp://127.0.0.1:7000"];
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
| The node, Docker | `docker run ghcr.io/aperiodic-io/leader0:0.9.0 --help` |
| Linux binaries, x86_64 and aarch64 | `leader0-0.9.0-<arch>-unknown-linux-gnu.tar.gz` and `SHA256SUMS` on the GitHub release |
| Rust | `cargo add leader0-client@0.9` |
| Go 1.25+ | `go get github.com/aperiodic-io/leader0/clients/go@v0.9.0` |
| Python | `pip install leader0-client` |
| TypeScript, Node.js and Bun | Build from [`clients/typescript`](clients/typescript/README.md); npm publication is planned for a later release |
| C and C++ | `leader0-client-c-0.9.0.tar.gz` and `leader0-client-cpp-0.9.0.tar.gz` on the GitHub release; CMake and pkg-config supported |

The container image supports `linux/amd64` and `linux/arm64`. Upgrade nodes before clients:
a newer client may use requests an older node does not understand.

## How it works

1. A producer sends a numbered batch to the node.
2. The node stores the batch in its group-committed log and fsyncs it before it acknowledges it.
   A byte-identical retry has the same batch identity and is stored once.
3. Consumers read from a committed cursor, a time or a stream's start; their cursors survive a
   restart of the node.
4. Selected streams tier to object storage, export to Iceberg or Delta, or are archived off-site.

Each writer's events have an exact order. Across writers, readers merge event-time ordered logs;
leader0 does **not** provide one global order across producers. Read
[Architecture](docs/ARCHITECTURE.md), [durability](https://leader0.com/docs/concepts/durability),
[ordering](https://leader0.com/docs/concepts/ordering) and
[guarantees and limits](https://leader0.com/docs/reference/guarantees) before relying on the
semantics in production.

## Benchmarks

See the [methodology, systems, caveats and raw runs](https://leader0.com/docs/benchmarks), or
reproduce them with the [public benchmark suite](https://github.com/aperiodic-io/market-message-broker-benchmarks).

## Is leader0 a good fit?

| A strong fit when you need… | Consider something else when you need… |
| --- | --- |
| Durable market-data capture and replay | One total order across many producers |
| Redundant collectors with event deduplication | Single-digit-microsecond intra-host messaging |
| Writes that keep going across a node's failure (Enterprise) | Full Kafka protocol and ecosystem compatibility |
| Many independent, per-writer ordered streams | Atomic transactions across streams |
| Self-hosted infrastructure with one Linux binary | A managed cloud service, or a macOS/Windows server |

An experimental Kafka listener is included for evaluation, not full Kafka ecosystem compatibility;
see [what it serves and refuses](docs/KAFKA-COMPATIBILITY.md). The detailed
[fit guide](https://leader0.com/docs/fit) explains these trade-offs and the operational limits.

## Documentation and project layout

Start with the [documentation home](https://leader0.com/docs/), then choose a path:

- **Run agent sessions:** [quickstart of the HTTP door](docs/QUICKSTART.md),
  [sessions on one node](docs/SESSION-LOG.md), [owned streams and forks](docs/FORKS.md), the
  [model providers' proxy](docs/PROXY.md), [session digests](docs/DIGEST.md),
  [querying traces](docs/QUERY-TRACES.md) and the [trace router](docs/TRACE-ROUTER.md). The HTTP
  door's gateway is not in this repository yet.
- **Build an application:** [Rust](https://leader0.com/docs/guides/rust),
  [Go](https://leader0.com/docs/guides/go), or the other [client guides](clients/).
- **Operate a node:** [configuration](https://leader0.com/docs/reference/config),
  [TLS and tokens](https://leader0.com/docs/operate/security),
  [monitoring](https://leader0.com/docs/operate/monitoring), and
  [backup and restore](https://leader0.com/docs/operate/backups).
- **Understand the system:** [architecture](docs/ARCHITECTURE.md),
  [memory model](docs/MEMORY.md), and [guarantees](https://leader0.com/docs/reference/guarantees).
- **Audit the engineering:** [verification record](spec/README.md) covering model checking,
  property tests, Kani proofs, fuzzing, real-process scenarios and their bounds.

| Path | Contents |
| --- | --- |
| `crates/node` | Streams, deduplication, retention, tiering, the export and the `leader0-node` binary |
| `crates/storage` | Segment log, group commit, indexes and crash recovery |
| `crates/wire` | Wire protocol, RPC framing and transport |
| `crates/kafka` | Experimental Kafka listener |
| `crates/wire-agents`, `crates/node-agents` | Agent sessions: context extents, forks and the traces export, as an addon to the node |
| `crates/models` | Protocol models and model checker |
| `clients/` | Rust, Go, Python, TypeScript, C and C++ SDKs, the Rust SDK's agent features and the trace codec |
| `crates/acceptance` | The acceptance scenarios' World and steps, against real node processes |
| `fuzz/` | Decoder fuzz targets |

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

leader0 is open source under [Apache License 2.0](LICENSE). Clustering (replication, repair,
failover, placement and the control plane) is the Enterprise edition's and is not in this
repository.
