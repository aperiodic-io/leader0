# Contributor instructions

Everyone who changes this repository, a person or a coding assistant, develops test first, covers
every feature with an acceptance scenario, verifies every new feature formally, respects the
storage and protocol invariants, and keeps every CI gate green. Keep changes small: the code that
was never written needs no review. How a pull request is signed and lands:
[CONTRIBUTING.md](CONTRIBUTING.md).

## Test-driven development

Every change is test-driven, fixes and review findings included:

1. **Write the test first.** It should encode why the behaviour matters: a unit test, a
   property test (`proptest`), or an acceptance scenario (`crates/acceptance/features/*.feature`),
   whichever reaches it.
2. **Run it and watch it fail** for the reason you expect, on the code before the change. A test
   that passes before the change proves nothing about it.
3. **Then change the code** until it passes. Then run the suites the change touches.

Say in the commit or pull request which test failed first. Where a test cannot fail first (a pure
refactor, a performance change), say so and say what covers it. Performance changes are covered by
the bench and perf gates.

## Acceptance tests

Every feature a client or an operator can observe has an acceptance scenario, in the same pull
request: a request or an answer on the wire, a config field, what a node does across a crash, a
restart or a peer's absence, what an operator reads in `/metrics` or the node's log. The scenarios
are `crates/acceptance/features/*.feature`, run against real `leader0-node` processes
(`scripts/acceptance.py`); their steps are in `crates/acceptance/src`. A scenario is tagged
`@node` (one node: it runs against `leader0-node-single`) or `@cluster` (more than one node, or a
cluster-only setting: it runs against `leader0-node`).

1. **Write the scenario with the feature's first test**, in the words of whoever uses it (what
   they configure, do and see), and watch it fail before the feature exists.
2. **One scenario per promise**, with the fault that would break it where there is one: the node
   killed, a peer down during the step, a file damaged, the log turned over by retention.
3. **Use the real path**: the node binary, its config file as an operator writes it, the client
   over TCP. A step never reaches into a node's memory.
4. **Slow or large scenarios** are tagged `@nightly` or `@stress`; the rest run on every pull
   request and must stay in the `acceptance` jobs' minutes.

Unit, property and model tests are what mutation testing runs, so a scenario is never the only
test of a branch in the code. A change no scenario can observe (a refactor, an internal
optimisation) says so in the pull request, and says which scenarios would notice if it broke
what they cover.

## Formal verification

Every new feature, and every change to a protocol, a file or wire format, or an invariant below,
comes with formal verification, in the same pull request. `spec/README.md` is the record: what
is checked, with which tool, to what bound, what is not and why.

1. **A property or model test reaches the new code** (`proptest` or deterministic invariant/model
   check, in a module named `props` or `model`, or `props_*` / `model_*`): a codec round-trips and
   refuses damage, a state machine agrees with a reference model after every step. CI's
   `gates` job fails if a line the pull request adds or changes in
   any crate's `src/` (`crates/*/src`, `clients/*/src`) is not run by one
   (`scripts/formal-gate.py`).
2. **A protocol model covers a protocol** (messages, crashes, retries, concurrent steps across
   threads or nodes, anything whose bugs are interleavings): extend the model in `crates/models`
   with the new action or fault, add the invariant it must keep, and run
   `cargo run --release --locked -p leader0-models -- pr`. Bounds the PR job finishes in minutes
   go in `pr`, bigger ones in `nightly`.
3. **A Kani proof covers a decoder of bytes from disk or the network** where Kani finishes
   (`#[cfg(kani)] mod proofs`): it never panics and accepts only what it should.
4. **A bug a model finds keeps its counterexample**: a config with `expect: Some("<Invariant>")`
   with the old behaviour, plus the failing test first (above).
5. **A protocol is modelled before it is built.** Write the model in `crates/models` and its
   invariants first, with a switch per rule of the design, and a config that turns each rule off
   and must fail: the model then says which rules the code needs and what each is for. Name the
   code in the model's comments (the function each action is) and the model in the code's (the
   rule each check keeps), and give the code a model test against a reference that takes the same
   steps.
6. **Run the gates before pushing**: the formal-coverage gate against the pull request's base
   (Commands, below), `cargo run --release --locked -p leader0-models -- pr`, and the diff's
   mutants (`scripts/mutants.sh`). It runs them from a checkout nothing else touches (a
   `git worktree` of its own): a branch switched under cargo-mutants makes mutants fail to
   build, which it reports as unviable, not as missed. Each mutant's killed tests leave their
   temp directories behind (tens of GB a run); the script gives them a `TMPDIR` it removes.
7. **A gate's finding is a finding about the code first.** A line no formal check runs, a
   mutant no test catches and a model test's counterexample have each been real defects here;
   read the line before writing the test that covers it.

Where a part cannot be verified this way, say so in `spec/README.md` (Not verified, and why) and
in the pull request.

## Commands

| What | Command |
|---|---|
| What CI would run, before it does | `scripts/ci-local.sh` (the committed branch against its merge base: lint, the tests of what the diff reaches, the formal gate, shuttle, the scenarios it reaches, the models where they changed; `--full` for every crate and scenario; `scripts/ci-local.sh lint tests` for some of it) |
| Format, lint | `cargo fmt --all` then `cargo clippy --workspace --all-targets -- -D warnings` and `cargo clippy -p leader0-acceptance -p leader0-acceptance-agents --test acceptance -- -D warnings` (`--all-targets` leaves the acceptance suites out) |
| Unit and integration tests | `cargo nextest run --workspace` (or `cargo test --workspace`) |
| The tests of one crate that start a node process (`crates/kafka`, `crates/router`, `crates/gateway` and its products, `crates/gateway-community`) | `cargo build -p leader0-node-agents --bin leader0-node-single-agents` first, then `cargo nextest run -p leader0-kafka` (a run of the workspace builds it; `LEADER0_NODE_BIN` names another) |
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

## Invariants you must not break

Each invariant has tests that fail if it breaks. Keep them failing for the right reasons.

- **Ack means durable.** Nothing is acknowledged before the bytes are on stable storage: the
  storage group commit returns only after `fdatasync` succeeds. An fsync error is fatal: the log
  refuses all further writes (`Error::Fatal`), and the node must restart and recover. Never retry
  an fsync and then ack. This covers the one-node binary's database (`streams.redb`: its checkpoint,
  the owned streams' copies) as well as its log: a failed write of it fences the node
  the same way (`summary::Db::fence_with`).
  Neither `leader0-node` nor `leader0-node-single` has an exception: both refuse write caching
  (`flush_delay_ms > 0`). The store and the WAL still have its path, for a node opened as an
  Enterprise one (`LocalNode::open_as`, which tests do): there a batch is acknowledged once
  written, durable at the deferred fsync (within the delay, before a segment is sealed), and a
  failed deferred fsync is just as fatal.
- **Records are self-validating.** Every record carries magic, length, CRC-32C, the segment
  generation and the start offset of its group. Recovery truncates only a torn final group and
  fails closed on damage that is followed by a later group.
- **Directory entries are durable.** Fsync the directory after creating, renaming or removing a
  segment, index or manifest file.
- **Batch identity is `(stream, writer, epoch, first_seq)`.** A byte-identical retry is a duplicate.
  Any other overlap is a conflict. Event time never resolves anything.
- **A replicate request is accepted only from an authenticated peer** and never fans out further.
- **Formats are versioned.** A change to the segment, index, manifest or wire format bumps its
  version constant. Old data either reads or is refused loudly, never silently truncated.

## Layout

| Path | What |
|---|---|
| `crates/storage` | `leader0-storage`: segment log, group commit, index files, manifest, recovery, retention |
| `crates/object` | `leader0-object`: the object store (S3, a directory, memory) by the names the nodes call it; the other crates take it as `object_store` |
| `crates/wire` | `leader0-wire`: the wire protocol, RPC framing, transport, the control plane's commands, and what a server of the protocol checks (`keys`, `serve`: its feature `serve`) |
| `crates/node` | `leader0-node`: the local node (WAL, stream store, summaries, tiering, dedup), the one-node binary `leader0-node-single` and the export's compactor beside the nodes, `leader0-export-compactor` |
| `crates/wire-agents`, `crates/node-agents` | the agents' wire (context extents, forks) and their addon to the node (`Agents`: the extents class, the event read, forks, the traces export), with its binary `leader0-node-single-agents` |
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
| `clients/` | the SDKs (Rust, Go, C, C++, Python, TypeScript), the Rust SDK's agent features (`rust-agents`) and the trace codec behind its C ABI (`codec`; the codec itself is `leader0-wire`'s) |
| `fuzz/`, `jepsen/` | fuzz targets; the Jepsen suite |
| `spec/README.md` | what is verified, how, to what bound, and what is not |

## Pull requests

- One logical change per commit, signed off (`git commit -s`). Messages: `area: what changed`,
  plus the test that failed first.
- Titles: `<type>(<scope>): <summary>`, type one of `feat`, `fix`, `perf`, `refactor`, `test`,
  `docs`, `build`, `ci`, `chore`; summary in the imperative, lower case, no final period.
- **A changelog entry is a file of its own**, `changelog.d/<slug>.md` (one or more `- ` list items,
  as `CHANGELOG.md` writes them). Do not edit `CHANGELOG.md` for it: every other open pull request
  that did would conflict. `scripts/release.sh set-version` gathers the files at a release.
- **Docs follow the code in the same pull request**: a change that makes a doc's description of
  the code wrong fixes the description.
- A deliberate performance regression needs a line in the pull request saying why, plus the
  `perf-gate` job's numbers (it compares the pull request with its merge base on one runner;
  it runs when a crate the nodes or the bench are built from, `clients/go`, `clients/rust`,
  `bench/perf-gate`, `Cargo.*` or the toolchain change, and on a pull request labelled `perf`).
- **A pull request is a draft until `scripts/ci-local.sh` passes on its head.** Paste the summary
  the script prints into the description: it names the commit and the merge base it is of, so run
  it again after a push. Then mark it ready. CI's runners are few and shared: a draft runs `lint`
  (which compiles everything, the acceptance suites too) and the `pr` job alone; a ready pull
  request runs every job, and again whole on each push. To run a draft's branch whole, ask for it:
  `gh workflow run ci.yml --ref <branch>` (`models.yml`, `perf-gate.yml` and `release.yml` too).
- Merge main into a pull request only for a conflict or for something on main that it needs.
- It merges once every job is green on its head, run while it was ready. A head that differs from
  such a one by a merge of main alone, with no conflict resolved by hand, needs only a check of
  the merge.
- The diff's mutants (`scripts/mutants.sh`) are run by the author and the
  result is in the pull request, each missed mutant given a test or a reason.
