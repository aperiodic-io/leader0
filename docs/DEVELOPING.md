# Developing Leader0

The commands and the layout that [AGENTS.md](../AGENTS.md) points to.

## Commands

| What | Command |
|---|---|
| What CI would run, before it does | `scripts/ci-local.sh` (the committed branch against its merge base: lint, the tests of what the diff reaches, the formal gate, shuttle, the scenarios it reaches, the models where they changed; `--full` for every crate and scenario; `scripts/ci-local.sh lint tests` for some of it) |
| Format, lint | `cargo fmt --all` then `cargo clippy --workspace --all-targets -- -D warnings` and `cargo clippy -p leader0-acceptance -p leader0-acceptance-agents --test acceptance -- -D warnings` (`--all-targets` leaves the acceptance suites out) |
| Unit and integration tests | `cargo nextest run --workspace` (or `cargo test --workspace`) |
| The tests of one crate that start a node process (`crates/kafka`, `crates/router`, `crates/gateway` and its products, `crates/gateway-community`) | `cargo build -p leader0-node-agents --bin leader0-node-single-agents` first, then `cargo nextest run -p leader0-kafka` (a run of the workspace builds it; `LEADER0_NODE_BIN` names another: `leader0-kafka`'s pass against `leader0-node` too, and CI's `acceptance` job runs them so) |
| Acceptance scenarios | `scripts/acceptance.py` builds what they run against and runs every suite as CI does; `scripts/acceptance.py node` (or `cluster`, `agents`) one suite, `scripts/acceptance.py <file.feature>...` those files. By tag: `cargo test -p leader0-acceptance --test acceptance -- --tags '@storage'` after `scripts/acceptance.py --build`, again after each change of a node or a plain `cargo build` (`LEADER0_NODE_BIN` names another node binary, `leader0-node-single` for the `@node` and `@community` ones; the agents' are `-p leader0-acceptance-agents`) |
| Config suite (other tools against a `dev` gateway; needs `uv`, Node 22) | `cargo build -p leader0-gateway-community -p leader0-node-agents && integrations/config-suite/run.py` (name tools to run some) |
| Protocol models (`crates/models`) | `cargo run --release --locked -p leader0-models -- pr` (`nightly` for the bigger bounds) |
| The real threads under shuttle | `RUSTFLAGS='-D warnings --cfg shuttle' cargo test -p leader0-storage -p leader0-node --lib model_shuttle` |
| Kani proofs | `env -u RUSTFLAGS cargo kani -p leader0-storage -Z stubbing` (also `-p leader0-wire`, `-p leader0-kafka -Z stubbing`, `-p leader0-node --lib --features export`, `-p leader0-export --lib --features export`, `-p leader0-cell --lib -Z stubbing`, `-p leader0-object --lib`, `-p leader0-otlp --lib`; kani-verifier 0.68.0) |
| Fuzz targets (nightly toolchain, cargo-fuzz) | `cd fuzz && cargo +nightly fuzz run <target> -- -max_total_time=60` (`cargo fuzz list`) |
| Formal-coverage gate | `cargo llvm-cov nextest --workspace --exclude leader0-models -E 'test(/(^\|::)(props\|model)(_[a-z_]+)?::/)' --lcov --output-path formal.lcov && scripts/formal-gate.py formal.lcov origin/main` |
| Coverage gate | `cargo llvm-cov nextest --workspace --lcov --output-path lcov.info && scripts/coverage-gate.sh lcov.info` |
| Wall-clock perf gate | `python3 bench/perf-gate/test_gate.py`, then `python3 bench/perf-gate/gate.py --base <dir> --head <dir>`: each dir holds `leader0-node`, `leader0-bench` (`cargo build --release -p leader0-cell -p leader0-bench`), `throughput` (`cargo build --release -p leader0-storage --example throughput`) and `go-sdk.test` (`go test -c` in `clients/go`); CI's `perf-gate` job builds both sides (the merge base's kept per base) and runs every row; `--shard k/n` runs a part of them |
| Instruction-count perf gate | `python3 bench/perf-gate/test_instructions.py`, then `python3 bench/perf-gate/instructions.py --base <dir> --head <dir>` (valgrind): each dir holds `instructions` (`cargo build --release -p leader0-bench --bin instructions`); CI's `instructions` job builds both sides (bench/perf-gate/README.md) |
| Mutants of a diff | `scripts/mutants.sh` (in a worktree of its own; result in `./mutants.out`; the tests' fsync is a no-op, `LEADER0_MUTANTS_SYNC=1` keeps it) |
| Several pull requests merged as one | `scripts/train-check.sh <pr>...` (merges them onto main in order in a worktree of its own, compiles, runs the unit tests and the scenarios they reach, and names the first that breaks the rest) |
| Whether a pull request's CI is still good after a merge of main | `scripts/green-since.sh <pr>` (its last green head, and whether main alone came in since; needs `gh`) |
| Jepsen suite (Docker, privileged containers) | `jepsen/run.sh build && jepsen/run.sh up 3 && jepsen/run.sh test --workload append --nemesis partition,kill --time-limit 300` (`down` after; jepsen/README.md) |

## Layout

| Path | What |
|---|---|
| `crates/storage` | `leader0-storage`: segment log, group commit, index files, manifest, recovery, retention |
| `crates/object` | `leader0-object`: the object store (S3, a directory, memory) by the names the nodes call it; the other crates take it as `object_store` |
| `crates/wire` | `leader0-wire`: the wire protocol, RPC framing, transport, the control plane's commands, and what a server of the protocol checks (`keys`, `serve`: its feature `serve`) |
| `crates/export` | `leader0-export`: what the nodes share: the object store's client, the archive's chunks, the derived Parquet export, and the export's compactor beside the nodes, `leader0-export-compactor` (feature `export`) |
| `crates/node` | `leader0-node`: the local node (WAL, stream store, summaries, tiering, dedup), and the one-node binary `leader0-node-single` |
| `crates/wire-agents`, `crates/export-agents`, `crates/node-agents` | the agents' wire (context extents, forks), the traces export (`Traces`, the cell's too) and their addon to the node (`Agents`: the extents class, the event read, forks), with its binary `leader0-node-single-agents` |
| `crates/gateway` | `leader0-gateway`: the tenants' door to the nodes, in the nodes' frames, over HTTP and to Kafka clients; who may do what is its `admit::Admit` hook (`admit::Operator`: the operator's tokens) |
| `crates/otlp`, `crates/proxy`, `crates/durable`, `crates/agents` | the gateway's products, each an `http::Adapter`: OTLP/HTTP, the model providers' proxy, Durable Streams, and MCP (with its tasks) and A2A; their tests open doors with leader0-gateway's `testkit` feature |
| `crates/gateway-community` | the gateway's process: the products its doors serve (`PRODUCTS`), its arguments, `dev` (which starts a node process), and the binary `leader0-gateway-community` |
| `crates/router` | the agent trace router: a tenant's spans delivered to its OTLP/HTTP destinations (a library: a gateway starts it) |
| `crates/cli` | the `leader0` command: the HTTP door from a shell |
| `crates/acceptance` | `leader0-acceptance`: the acceptance suite: its scenarios (`features/`), their runner, World and steps; no dependency on a cluster's crate |
| `crates/cell` | `leader0-cell`: the engine of one replicated log, and its binary `leader0-node` |
| `crates/testkit` | `leader0-testkit`: a node process for a test of what stands in front of the nodes, which links none |
| `crates/acceptance-agents` | the agents' acceptance scenarios (`features/`, of one node), on that World and its steps |
| `crates/kafka` | `leader0-kafka`: the experimental Kafka listener, a binary beside the nodes (docs/KAFKA-COMPATIBILITY.md) |
| `crates/bench`, `bench/perf-gate` | `leader0-bench`, the driver of the wall-clock perf gate and of many streams, and the gate that compares a pull request with its merge base |
| `bench/scale` | what a node of 500,000 streams is defined by, measured on one node or three (`scale.yml`, by hand) |
| `bench/agentflow`, `bench/traces-export` | benches run by hand: an agent workflow platform on Leader0 and on PostgreSQL (a workspace of its own), and what the traces export stores of what it was sent |
| `crates/models` | `leader0-models`: the protocol models and their checker |
| `integrations/config-suite` | the tools that need configuration only, each run as `docs/integrations/` prints it and read back (its README) |
| `clients/` | the SDKs (Rust, Go, Python, TypeScript), the Rust SDK's agent features (`rust-agents`) and the trace codec behind its C ABI (`codec`; the codec itself is `leader0-wire`'s) |
| `fuzz/`, `jepsen/` | fuzz targets; the Jepsen suite |
| `spec/README.md` | what is verified, how, to what bound, and what is not |

