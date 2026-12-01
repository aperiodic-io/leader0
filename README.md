# Precog Core

The open core of Precog: a durable event broker that runs as one node. Each writer numbers its own
events, a batch is acknowledged only once it is fsynced, and a byte-identical retry is a duplicate.

- `crates/storage`: segment log, group commit, recovery, retention
- `crates/node`: the Community node (`precog-node-community`): streams, dedup, compaction, cursors and reader groups
- `crates/wire`, `crates/extents`: the wire protocol and the extents codec
- `crates/gateway`: the gateway (frames and HTTP)
- `clients/`: the SDKs (Rust, Go, Python, TypeScript)

```bash
cargo build --release -p precog-node --bin precog-node-community
```

Getting started: [docs/QUICKSTART.md](docs/QUICKSTART.md). Design: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).
What is formally verified: [spec/README.md](spec/README.md).

Clustering, replication and the tenant control plane are in Precog Enterprise.

Licensed under [Apache-2.0](LICENSE).
