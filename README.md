# Leader0

Leader0 is a durable, leaderless message broker for market data. Collectors append, archivers read,
and nothing changes under either: every append is fsynced before it is acknowledged, a standby
collector's duplicates are dropped by the broker, a reader's cursor is valid on every node, and
compacted streams keep the newest value of every key.

This repository is Leader0's open core (Apache-2.0): the single-node Community server, its storage,
the wire protocol and the Rust and Go SDKs.

| Path | What |
|---|---|
| `crates/storage` | The segment log: group commit, indexes, recovery, retention |
| `crates/node` | The node: streams, dedup, packs, and the Community binary (`leader0-node-community`) |
| `crates/wire` | The wire protocol, framing and transport |
| `clients/` | The Rust and Go SDKs ([clients/rust/README.md](clients/rust/README.md)) |
| `fuzz/` | Fuzz targets of the decoders |

The design and its guarantees are in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md), memory use in
[docs/MEMORY.md](docs/MEMORY.md), what is verified and how in [spec/README.md](spec/README.md).

```sh
cargo build --release -p leader0-node --bin leader0-node-community
cargo test --workspace
```

This repository is exported from Leader0's main repository, so it takes no pull requests: please
open an issue.
