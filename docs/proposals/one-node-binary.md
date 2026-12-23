# Proposal: one node binary, and adapters that need only its protocol

Status: proposed; the owner decided on 2026-12-23 that **both moves are done**: Leader0's one
engine carries forks, extents and event reads for every user, and the gateway and its adapters
stop linking the node. Nothing here is built. Line numbers are of `e4b1c48` (2026-12-23). A
number is from the code, or measured where it says so, or marked *estimate*.

Words used below. An **extents class** is a stream class whose events are stored as what each adds
to the one before it. Such events form a **chain**, which starts at a **root** and cannot be read
without it (the code says *arena* for a chain). An **event read** asks a node for one event of a
chain, rebuilt. A **fork** is a new owned stream that starts with the first events of another. The
**plain build** is a node without these three (`NoAddon`), and the **agents' build** is one with
them (`Agents`). An **adapter** is one of the gateway's crates and products: `gateway`, `otlp`,
`proxy`, `durable`, `agents`, `router`, `kafka`, `cli`, `gateway-community`.

## Summary

1. **First, adapters stop linking the node** (move 2). The server-side types they share with it
   move to `leader0-wire`, behind a feature. Their tests and `dev` start a node process. A CI check
   keeps it so. This is mechanical and each step can be undone by a revert.
2. **Then, the two builds become one** (move 1). Extents, event reads and forks move into
   `crates/node` and `crates/wire`, and the Rust SDK's agent features into `leader0-client`. The
   `Addon` hook, the `agents` feature and three of the four node binaries go. `leader0-node` is the
   one that stays, and `serve --single` runs it as the one-node binary does today.
3. **The traces table leaves the node** for a crate that reads streams with `leader0-client`, run
   beside the gateway that wrote the spans. The export of plain events stays in the node.
4. **The upgrade is of the whole cluster at once**: stop every node, install the one binary, start.
   Rolling upgrades are out of scope until v1.0, by the owner's decision of 2026-12-23. A node that
   meets a config, a directory or a peer it cannot serve refuses it by name.
5. **No file, message or record changes format.** The peer protocol goes up by one all the same, so that
   nodes of two builds refuse each other. What changes
   for an operator is the one-node binary's command line, where a traces table is configured, and
   `dev`'s new `--node-bin`.

16 pull requests, 7 for move 2 and 9 for move 1 ([Order](#order)).

## What the code does today

### The node

| Point | State | Where |
|---|---|---|
| The hook | `Addon`: a constant, a type and eight functions, the type parameter of `LocalNode<A>` | `crates/node/src/addon.rs:23`, `crates/node/src/node.rs:507` |
| Who implements it | `NoAddon` (every call compiles away) and `Agents` | `addon.rs:75`, `crates/node-agents/src/lib.rs` |
| Where it is generic | 26 files of `crates/node` and `crates/cluster` outside the hook itself, and the tenancy hook's `type Addon` | `crates/cluster/src/control.rs:91` |
| A plain build and an extents class | it refuses to start, naming the class, before it writes anything | `crates/node/src/node/start.rs:209` |
| A plain build and an event read or a fork | it decodes each and refuses it by name; 0.9.0 does too | `NOT_IN_BUILD`, `addon.rs` |
| A batch whose chain's root is gone | the agents' build takes no copy of it; the plain build has no such rule | `orphan`, `node.rs:983`; `crates/cluster/src/node/replicate.rs:45` |
| The two builds' files and messages | the same; a data directory moves between them | `crates/acceptance-agents/features/no-agents.feature` |

There are four node binaries:

| Binary | Crate | Released | Differs by |
|---|---|---|---|
| `leader0-node` | `cluster` | yes, and the image | the cluster; mimalloc |
| `leader0-node-single` | `node` | not yet by this name (0.9.0 has `leader0-node-community`) | one node; glibc's allocator; `NodeConfig::alone` |
| `leader0-node-core-agents` | `cluster`, feature `agents` | no | `leader0-node` with `Agents` |
| `leader0-node-single-agents` | `node-agents` | no | `leader0-node-single` with `Agents` |

So move 1 takes away no name a release has, except the one-node binary's, which is already due to
change its name in the next release.

**The traces table is more than a list of columns.** `crates/node-agents/src/export.rs` holds two
things. `decode` and `resume` rebuild the events of a chain for an export of any kind, and belong
with extents. The rest is the kind `otel_traces`: a table of spans, and a second table that holds
each distinct message once. The second is committed in an order with the first, and reads the
node's delete floors and the class's retention (`:485`, `:486`, `:748`). It plugs into the exporter
through a second hook, `export::Ext` (`crates/node/src/export.rs:196`), with 14 functions.

**The published crates.** `leader0-wire` and `leader0-client` are on crates.io. `leader0-codec`,
which extents need, is not. It depends on `anyhow` and `zstd`, and `leader0-wire` has both already.

### The adapters

| Crate | What it uses of `leader0-node` outside tests | Crates in its tree, with the node and without |
|---|---|---|
| `gateway` | `keys::{parse_key, digest, reaches_ledger, LEDGER}`, `constant_time_eq`, `rate_key`, `TokenConfig`, `TlsConfig`, `warn_unbounded`, `Need`, `need`, `names_its_writers`, `answer_bound`, `Feeds`, `Stalled`, `retried`, four bounds, `clock` | 198, 121 |
| `kafka` | `constant_time_eq`, `TlsConfig`, `Stalled` | 192, 96 |
| `router` | `keys::is_id`, `retried` | 202, 162 |
| `otlp`, `durable`, `agents` | nothing: a doc comment and tests; each `Cargo.toml` still names it as a normal dependency | 199 each; 122, 125, 162 |
| `proxy`, `cli` | nothing; they get it through `gateway` | 199, 159 (`proxy`) |
| `gateway-community` | `dev` runs a `LocalNode<Agents>` in its own process | |

(`cargo tree -e normal`, with `--prune leader0-node`; a crate that only the node needs is still
counted if another path leads to it.)

`NodeConfig` is used by `testkit`, `dev` and tests alone. Tests reserve a port with
`test_util::reserve` in 66 places. In about 14 places a test reaches into the node in its own
process (`node.shutdown`, `node.metrics`, `node.append`, `node.owned_control`,
`store.stream_bytes`, `store.watched`); the others only talk to it over TCP.

**What the link costs.** The mutation runs and the formal gate already look at a pull request's
changed lines alone, and #159 made the workflows start by path. So move 2 saves little there. It
saves compiling:

- After a change in `crates/node/src/lib.rs`, building the tests of the nine crates again takes 24 s
  (55 s of CPU; a 4-core VM, debug build, one run with everything else built). `cargo check` of the
  same takes 4 s. After move 2 a change of the node rebuilds the node's binary and none of them.
- A clean build of the gateway compiles 121 crates in place of 198, and of the Kafka listener 96 in
  place of 192.

It also lets an adapter's change be built and reviewed with no node code in reach, and stops an
adapter from calling into the node past its protocol.

## Move 2: adapters over the protocol

### Target

```
leader0-wire  (+ feature `serve`)      leader0-client
      ^         ^                        ^
      |         +------------+-----------+
leader0-storage              |
      ^                      |
leader0-node                 gateway, kafka, router, otlp, ...   (no edge to leader0-node)
      ^                      |
leader0-cluster              | dev-dependency
      |                      v
  leader0-node (binary) <-- leader0-testkit  (starts the process; links no node crate)
```

It stays **one workspace** with one version. A second repository would need a pin and two pull
requests for each change of the protocol.

### Where the shared types go

To `leader0-wire`, in two modules behind the feature `serve`, which is off by default:

| Module | Holds | From |
|---|---|---|
| `leader0_wire::keys` | `parse_key`, `digest`, `constant_time_eq`, `is_id`, `LEDGER`, `reaches_ledger`, the audit stream's name, the key's times, `Presented` | `crates/node/src/keys.rs`, whole |
| `leader0_wire::serve` | what any server of the protocol checks: `Need`, `need`, `names_its_writers`, `answer_bound`, `TokenConfig`, `TlsConfig`, `warn_unbounded`, `Limiter`, `rate_key`, `Feeds`, `Stalled`, `retried`, the connection's bounds, `private_dir`, `private_file` | `node.rs`, `node/config.rs`, `node/feeds.rs`, `stalled.rs` |

- **The key code moves and is never copied.** The file moves whole, in a pull request that changes
  nothing else, so its diff is a rename. The old paths go in the same pull request, with no
  re-export: `leader0-node` is not published, and no compatibility is kept before v1.0. A test greps
  the workspace for a second definition of `constant_time_eq`, `parse_key` or `digest` and fails on
  one.
- **The feature keeps the SDK's surface as it is.** `leader0-wire` is on crates.io only because
  `leader0-client` needs it. `serve` is documented as the servers' half, which may change in any
  minor version. `ring` becomes a direct dependency of it; it is in the tree already, through
  `tokio-rustls`.
- *Considered:* a new unpublished crate for these types. It keeps them off crates.io, but `need`
  matches on every `Control`, so each new request would be a change in two crates.
- **`clock`.** The gateway re-exports `leader0_storage::clock`. `leader0-wire` has a private clock of
  its own with two of the functions; it gets the rest, and is public under `serve`. The simulator
  needs one clock to be read by all, so `leader0-storage`'s stays the node's.

### A node for the tests: `crates/testkit`

An unpublished crate, `leader0-testkit`, which depends on `leader0-client`, `leader0-wire` and no
node crate. It starts a node process and gives its address and a client:

```rust
let node = leader0_testkit::node().stream("acme/*", json!({ "extents": true })).start().await;
node.addr(); node.client(); node.kill(); node.restart().await;
```

- **Which binary.** `LEADER0_NODE_BIN` if it is set, as for the acceptance suite; else
  `leader0-node` in the target directory the test runs from; else the test fails and prints the
  `cargo build` to run. It never builds one, because two tests would then wait on one build lock.
- **A stale binary** is the new risk: a developer changes the node and tests an adapter against the
  old build. The testkit compares the binary's time with the newest file of the node's sources and
  prints one line if the binary is older. CI always builds first.
- **Small hosts.** The config it writes sets the disk and memory reserves to 0 and segments to 1
  MiB, as `test_util::single` and the gateway's `one_node` do, or a test's writes are refused on a
  host with little free.
- **Ports** are reserved as today: bound with `SO_REUSEADDR` and not listening until the node binds
  it. That works between processes too.
- **It ends with its test.** The handle kills the process when it is dropped. For a test that
  aborts, the child asks the kernel for a SIGKILL at its parent's end (`PR_SET_PDEATHSIG`). Linux
  sends it when the *thread* that started the child ends, so the testkit starts children from one
  thread it keeps for the process's life.
- **Faults get closer to real.** `node.kill()` is SIGKILL, which no test in one process can do.
- **What tests lose.** The places that reach into the node read `/metrics`, `Status` or the
  stream instead. `store.watched` has no such answer; its test moves to `crates/node`, or the count
  becomes a metric. No test on tokio's paused clock starts a node today, and none may: a paused clock
  jumps ahead while a process answers.
- **Docker.** `clients/rust` already has a `testkit` feature that runs a cluster from the published
  image, for users. This one is for the workspace, where the binary is the code under test.

**Start-up, measured** (4-core VM, debug build, from `serve` started until its port took a
connection):

| Binary | Segment | Median | Highest | Runs |
|---|---|---|---|---|
| `leader0-node-single-agents` | 1 MiB (the testkit's) | 21 ms | 26 ms | 30 |
| `leader0-node` | 1 MiB | 28 ms | 34 ms | 20 |
| `leader0-node-single-agents` | 64 MiB (`dev`'s) | 70 ms | 91 ms | 30 |
| `leader0-node-single-agents` | 1 GiB (the default) | 784 ms | 997 ms | 5 |

About 520 tests are in these crates and fewer start a node, so the whole cost is under 15 s of
process starts, spread over the cores (*estimate*: 520 × 28 ms). A node in the test's process writes
the same segments, so part of it is paid today. The segment's size matters far more than the
process.

**Coverage and mutants.** The adapters' own gates (`scripts/coverage-gate.sh`) are not touched: their
code still runs in the test. What the adapters' tests cover of `crates/node` is no longer counted
for it; PR 5 measures the node's coverage with and without before it lands, and a line that only an
adapter's test ran gets a test in `crates/node`. For mutants: one of the node no
longer builds and runs the adapters' tests, and one of an adapter runs against a node with no mutant in
it. `scripts/mutants.sh` and the `cargo llvm-cov` jobs use target directories of their own, where no
node binary is, so PR 4 has both build the node once, before the tests, and set `LEADER0_NODE_BIN`.

### `leader0 dev`

`leader0-gateway-community dev` starts `leader0-node` as a child and serves the door in its own
process.

- **It finds the node** beside its own binary, then on `PATH`, or where `--node-bin` says. With none
  it stops, says where it looked and how to install one. It does not download anything.
- **The directory stays**: `./.leader0/token` and `./.leader0/node`, so a developer's streams are
  there after the upgrade. The node's config is written as JSON to `./.leader0/node.json`, owner-only,
  with a new node token each run, as today.
- **They end together.** Ctrl-C ends the door's requests and then drains the node. A terminal sends
  SIGINT to every process in the foreground group, and the node drains on SIGTERM alone
  (`crates/node/src/sigterm.rs`), so the child gets a process group of its own and the door sends it
  SIGTERM. A door that is killed takes its node with it (the parent-death signal, set on the main
  thread; the child checks after it that its parent is still there. It needs one `unsafe` block,
  which the workspace denies by default). A node that ends makes `dev` end with its status, and say
  so.
- **The node's log** goes to `./.leader0/node.log`. `dev` prints its last lines if it fails to start.
- **What is lost** is one binary that does everything. The gateway has never been released, so no
  user has that today. A release that ships it puts both binaries in one tarball.

### Invariants

| Invariant | How it is kept |
|---|---|
| Ack means durable | No code on the write path changes. Adapters already answer after the node's answer. |
| A replicate request comes only from an authenticated peer | `constant_time_eq` and `parse_key` move unchanged, with their tests. An adapter has no function left that could append without the protocol's token check. |
| Formats are versioned | Nothing on disk or on the wire changes. |
| The others | Not touched. |

### Versions and rollback

The boundary is the client protocol, and it has a version. A node says its own in its answer to a hello,
and the client refuses a node it cannot speak to (`peer_protocol`, `crates/wire/src/proto.rs:1137`). A
gateway is a client. Until v1.0 the gateway is upgraded with the cluster, in the same stop. What changes
with this move is that a gateway *can* meet a node of another release: until now both were linked from
one commit in `dev` and in tests. PR 5 adds a scenario with a node that says a protocol too old: the
gateway answers 503 and logs the number.

Each pull request of this move is undone by a revert.

### Names, docs, CI

- **Crates:** new `leader0-testkit` (unpublished). `gateway`'s feature `testkit` stays, for doors, and
  takes its node from there. `leader0-wire` gains a feature.
- **The check** (PR 7): `scripts/adapter-deps.py` reads `cargo metadata` and fails if an adapter
  reaches `leader0-node`, `leader0-storage` or `leader0-cluster` by any path of normal, build or
  dev-dependencies. It looks at the whole tree, because `proxy` and `cli` name no node and link it
  all the same. It has a `test` mode, as the other scripts do, with an edge added and caught.
- **CI:** the jobs that test adapters build the node binary first and set `LEADER0_NODE_BIN`.
- **Gates:** `crates/testkit` gets a reason in `scripts/formal-gate.py`'s list of exemptions, as
  `crates/acceptance` has one, since only tests run it.
- **Docs:** AGENTS.md (Commands, Layout), `docs/QUICKSTART.md` (`dev`).

### Verification

- **No protocol changes, so no new model.** The moved code brings its property tests. The formal gate
  passes over a line that moved unchanged to a new file, and `scripts/mutants.sh` over a rename.
- **Kani:** `parse_key` takes bytes from the network. If Kani finishes on it, the proof goes to
  `-p leader0-wire`'s; if not, `spec/README.md` says so.
- **Scenarios:** `dev` with its door killed (the node ends, and the next `dev` serves every
  acknowledged event); `dev` with its node killed; `dev` with no node binary; the gateway in
  front of a node whose protocol is too old.

## Move 1: one engine

### Target

- **`crates/node`** has `extents.rs` and `fork.rs`. `LocalNode` has no type parameter. A class is
  checked by its `extents` field alone, where `A::ON` stood.
- **`crates/wire`** has `extents.rs` and `fork.rs`, from `crates/wire-agents`.
- **`leader0-client`** has `extents`, `sessions`, `messages` and `fork`, from `clients/rust-agents`.
  `Client::fork` and `Client::event` are methods, no longer an extension trait's.
- **`leader0-node`** is the only server binary.
- Gone: `crates/node-agents`, `crates/wire-agents`, `clients/rust-agents`, `crates/acceptance-agents`,
  `addon.rs`, `export::Ext`, `NoTenants`' parameter and `Tenancy::Addon`, the feature `agents`,
  and the binaries `leader0-node-single`, `-single-agents` and `-core-agents`.

What stays: `node::ext::Ext`, by which the cluster and its tenancy attach to the local node. It is a
`dyn` hook with a different job, and the Enterprise edition is built on it.

### The append path

Today a plain build answers `class_refuses` and `orphan` with a constant. The agents' build parses the
stream's name and looks its class up, on every append and every copy. With one engine every user
would pay that. So the node keeps one flag, whether any class it knows sets `extents`, read before
either lookup. The config sets it at the start. A tenant's class sets it when the control plane
applies one, before the class is used; it is never cleared while the node runs, which costs a lookup
and is never wrong. The perf gate and the instruction-count benches compare PR 10 with its base, and
the aim is that a node with no extents class shows no difference.

### `serve --single`

`leader0-node` with a config of one node already serves one node. The one-node binary differs from it
in what it promises for good, so that becomes a flag:

| | `serve --single` | `serve` |
|---|---|---|
| `NodeConfig::alone` | true: every batch is acknowledged at its one copy, so a rebuilt dedup window counts as acknowledged (`start.rs:349`) | false: this node may get peers later |
| Peers, copies, the control plane, write caching, a cluster's data directory | refused by name (`edition`, `node/config.rs:1013`) | taken |
| Runtime | one thread unless `--threads` | the same already (`flavor`, `crates/cluster/src/cli.rs`) |
| Allocator | mimalloc | mimalloc |

- **It is a flag and not a config field**, because `alone` is set by the binary and never by a file
  today, for the reason its comment gives: a file is copied to a node that then gets peers.
- **The allocator is a real change.** `docs/MEMORY.md` keeps the one-node binary on glibc after a
  measurement in which mimalloc used 14-17% more memory on the owned-stream rows. That was at a purge
  delay of 0; the 250 ms that `leader0-node` ships was not measured there. PR 14 runs those rows and
  the `@memory` scenarios first. If a bound breaks, the fix is `--single`'s purge delay, not a second
  binary.
- **Size.** In 0.9.0 (x86_64) `leader0-node` is 30.2 MB and the one-node binary 23.0 MB, so an edge
  user's file grows by about 7 MB. The code of move 1 adds little to that (*estimate*: under 1 MB).
  A `leader0-edge` of its own would save it, at the price of the second build this plan removes.
- **`backup` and `restore`.** The one-node binary's `restore` reads a backup file into an empty
  directory; `leader0-node`'s reads the archive. `leader0-node restore --from` takes both: a URL is
  an archive, as now, and a path is a backup file. `backup` and `scrub` are in both already.
- **The node's feature `enterprise`** only chooses the default number of copies for a config made in
  code. It goes, and `NodeConfig::single` counts its nodes as `NodeConfig::parse` does.

### The traces table

Three ways to take `otel_traces` out of the node:

| | A. A reader beside the gateway | B. Tables described in the config | C. Keep it in the node |
|---|---|---|---|
| The node knows of OpenTelemetry | no | no; its export learns to keep a second, deduplicated table for any key | yes |
| New mechanism | the table writer as a library; a reader with a position in the table | a small language for lists, hashes and side tables, whose errors a user debugs | none |
| Changes when OpenTelemetry's names change (#119) | with the gateway, which already maps them | in each user's config | with the node |
| Costs | each span is read once more over the network; a process to run | the node keeps the memory of the messages seen | the reason for the move |
| Its writer's memory | outside the node | inside | inside |

**A is recommended.** Spans reach Leader0 through the gateway's OTLP door, so whoever has traces
already runs a gateway. B would build a general feature for one user of it.

- **`crates/table`**: what writes a table, with no node in it (floors, classes and the log are asked
  through a trait that the node implements): the Delta and Iceberg logs, Parquet,
  the partitions, compaction, checkpoints. It comes out of `crates/node/src/export.rs` and its
  modules, and the node's exporter uses it for the envelope and for `columns`, as today.
- **`crates/traces`**: `leader0-gateway-community export-traces --config`. It reads with a consumer,
  asks for accept times (`ReadCursor`'s `times`), decodes chains as any reader does, and writes the two
  tables. A process of its own, so that Parquet's memory is not the door's.
- **Its config** says what the class's `export` flag and the node said before: the streams by
  pattern, the table's URL and options, the scope under it (`_`, a tenant's id, or none for a table
  of one node), `retention_ms` (it was the class's `remote_retention_ms`), the interval and the file
  size.
- **Its position is in the table**, as the node's is: a `txn` for each writer log, in the same
  version as the files. A crash between the two is not possible, and no consumer group is needed.
- **Two writers** are safe by two rules together, for each of the two tables. A commit is
  `PutMode::Create`, so one of two wins a version. The other reads the table again and drops what it
  holds if a watermark of a log it read has moved (`catch_up`, `export.rs:2637`). The first alone would
  let the second writer commit the same spans one version later.
- **Deletes.** The node looks up every topic's floor in its own store on each pass
  (`export.rs:2461`). For the reader each is a request, and OTLP makes a stream of each
  conversation. So it asks `Floor` for the streams of the files it is about to write, and in turn
  for those with live files in the table, a bounded number a pass. A deleted stream's rows then
  leave the table within one round, and not at the next pass. `Floor` is one node's answer, which
  may be behind; the round asks again. PR 13 measures a round at 100,000 streams. If it is too long,
  a request for several streams comes first.
- **No dedup window.** `otel_traces` takes streams of an extents class alone, and those take no dedup
  id. The watermarks are all it needs.
- **Existing tables go on.** The paths under the scope, the columns and the `txn` names stay, so it
  continues a table that a node built from source has made. Stop the node's export first.
- **A cluster.** The node's exporter ran on each stream's archiver. One reader covers a cluster. A
  second one for the same table wastes its reads. No lease is planned.
- **The export of plain events never held retention back**, and neither does this: what expires
  before it is read is counted as skipped.

Until PR 13 the one binary refuses `otel_traces` by name and `leader0-node-single-agents` is still
built from source for it, so nobody loses the table in between.

### Upgrade and rollback

**Rolling upgrades are out of scope until v1.0**, by the owner's decision of 2026-12-23. No cluster is
meant to run two builds, so there is no order of nodes to prove and no model of a mixed cluster. What
stays is the rule of AGENTS.md: *formats are versioned*, and what a node cannot serve it refuses by
name.

What an operator does:

| | Upgrade | Rollback |
|---|---|---|
| 1 | stop every node (SIGTERM: each drains), and the gateways | stop the writers that store chains, the gateway and the router among them, and take the class away from every tenant |
| 2 | install `leader0-node` on each | stop every node |
| 3 | change the one-node binary's command line, if that is what runs | take the extents classes out of every config |
| 4 | add an extents class to every node's config, if one is wanted | install the older binary on each |
| 5 | start every node, then the gateways and SDKs of the same release | start every node |

- **Nothing on disk is converted**, so an upgrade takes as long as a restart. The cluster serves nothing
  between steps 1 and 5. A client's appends wait and are retried until their deadline, as in any outage.
- **Before a stream gets the class**, check three things. The class takes no `retention_bytes` and
  is not `compacted`: a node does not start with either. It takes no dedup id: such an append is
  refused. And chains written while the stream was plain may have lost their root to its retention
  already; the gateway stores chains in every stream but those under `<tenant>/agents/`, whatever
  the class.
- **What a rollback needs besides.** 0.9.0 refuses the log of a node that ran with write caching (its
  manifest is version 3), and a control plane that holds a tenant with an extents class. Each is refused
  by name, with nothing written. The changelog of the release lists every such format.
- **SDKs go with the cluster.** `OLDEST_PEER_PROTOCOL` is what a client takes too
  (`crates/wire/src/client.rs:293`; Go has its own pair in `clients/go/wire.go`). Once it equals the
  current version, a client of the new release is refused by an older cluster.
- **After a rollback, retention may cut chains.** The bytes of every acknowledged batch stay until their
  retention, but the older build keeps the stream as a plain one, and an event whose root is cut
  cannot be rebuilt. Whoever needs those events reads them before step 1.
- **A class is added and removed the same way later on**: in every node's config, with every node
  stopped.

**What keeps a mistaken mixed cluster safe:**

| Mistake | What refuses it |
|---|---|
| An older or plain node is started with an extents class in its config | It does not start: "extents is not in this build", before it writes anything (`start.rs:209`). This is the guard that counts, and 0.9.0 has it. |
| An older node, without the class in its config, joins nodes that have it | The peer protocol. The compatibility cleanup, which comes before this move, sets `OLDEST_PEER_PROTOCOL` equal to `PEER_PROTOCOL`, so a node refuses any peer of another version by name. This has to hold on both sides of a dial, for a newer version too: today only the side that dials checks (`crates/cluster/src/node/peer.rs:234`), and it takes any version from the oldest up. The side that is dialled has to check a peer's hello before it answers (`serve_conn`, `crates/node/src/node/listen.rs`), and reads a missing version as 0. Without that the older node would take copies as a plain stream's and cut chains, since `orphan` is false in it. |
| An event read or a fork reaches an older node | "not in this build", with nothing done |
| An older node opens a directory with a file of a later format | refused by the file's version, as now |
| A refused older node is left running | It serves its own clients what it holds, and takes writes of one copy. The runbook says to stop it. |
| Two nodes of the one binary have different classes in their configs | Nothing (question 7). The node without the class cuts chains that the others keep. The runbook says that every node has the same. |

**The peer protocol goes up by one**, in PR 10, and the oldest one taken goes up with it. No message
changes. The version is raised because a plain node built after the cleanup and before PR 10 says the
same number, and would be taken as a peer.

**A tenant's class** comes through the control plane's log, not from files. A plain build refuses a
snapshot that holds an extents class, and stops its plane at one a leader sends (`unserved`,
`crates/cluster/src/control.rs`). With one build no node is plain, and PR 15 removes the rule.

### Invariants

| Invariant | How it is kept |
|---|---|
| Ack means durable | `class_refuses` runs before a batch is stored, `orphan` before a copy is; both only refuse. A fork's copies are ordinary owner appends, acknowledged as such. `crates/traces` acknowledges nothing. |
| Records are self-validating | A chain is inside events. The record, its CRC and recovery do not see it. |
| Directory entries are durable | Not touched; `trim_arenas` and `cut_arenas` drop through the store, as plain retention does. |
| Batch identity | A chain's producer never sends a batch again and takes no dedup id (`Transform::on`). That moves unchanged. |
| A replicate request comes only from an authenticated peer, and goes no further | `orphan` answers a copy with `Conflict` after the peer was authenticated. A fork is run by the node that was asked and appends through the new stream's owner. |
| Formats are versioned | No format changes; the peer protocol goes up by one, with the oldest one taken. The codec's frame has a version byte of its own already. If building this finds a change is needed, its constant goes up and this section says how it rolls. |

### Names, packages, docs

| What | Change |
|---|---|
| Release tarball | `leader0-node` alone. `release.yml`, `release.sh`, `third-party.py` and `shipped-features.sh` name one binary. |
| `leader0-node-single`, `leader0-node-community` | gone. `docs/releases/` gives the new line: `leader0-node serve --single --config …`. No alias: the next release changes the name either way. |
| Image | the same name; it holds `leader0-node` already |
| crates.io | `leader0-codec` is published first (PR 8), then `leader0-wire` and `leader0-client` depend on it |
| `leader0-client` | adds modules. `Producer<T>` and `Consumer<R>` keep their hooks `Transform` and `Rebuild`, because the agent features plug into them; whether they stay public is for a later change. `publish = false` crates disappear with no user. |
| npm, PyPI, Go | no change of name or API: each has its forks and extents already, or does not offer them. Their docs drop "a node of the agents' build". |
| `StreamConfig::extents`, `Fork`, `ReadEvent` | the same spelling, now served by the released binary |
| Acceptance | `crates/acceptance-agents`' features go to `crates/cluster/tests/acceptance/features` or, those of the gateway and its products, to a crate `crates/acceptance-gateway`, which needs a gateway and other tools' clients. The CI matrix is `node` (`--single`), `cluster`, `gateway`. |
| `no-agents.feature` | "the build without agents" becomes the previous release (`scripts/previous-node.sh`): it refuses the class by name, and a cluster stopped whole goes to it and back. `upgrade.feature` runs nodes of two releases side by side; the cleanup turns it into stops of the whole cluster. |
| Coverage gates | the moved files keep their 98%, by path, where the crates around them have 83%. `scripts/coverage-gate.sh` fails on a path with no lines, so each of PRs 9 to 15 edits it as it empties a crate. `crates/table` starts at the node's gate, `crates/traces` at 98%. |
| Formal gate | it passes a line moved unchanged to a new file, not one that lost its `<A>` or changed a `use`; those need a property or model test that runs them, which the moved tests mostly are |
| `fuzz/` and `bench/agentflow` | workspaces of their own that depend on `crates/wire-agents`, `leader0_node::export` and `clients/rust-agents`. CI builds the first and nothing builds the second. PRs 9 and 11 change both, with their lock files. |
| `perf-gate.yml` | `crates/table` is added; `crates/node-agents` goes |
| Docs | AGENTS.md (the layout, the commands), README, `FORKS.md`, `SESSION-LOG.md`, `QUERY-TRACES.md`, `QUICKSTART.md`, `ARCHITECTURE.md`, `MEMORY.md`, `RELEASING.md`, `METRICS.md`, `spec/README.md`, a runbook for the first extents class; each in the pull request that makes it wrong |

### Verification

**No new model for the node.** What is served, `ExtentsRead`, `ExtentsTrim` and `Forks` cover
already, each with a case for every rule that fails without it, and their comments get the new
paths. The refusals have no interleaving: each is a function of a config, a version or a hello,
checked before anything is written or sent. Property tests cover them:

- any config with an extents class, on the previous release's binary: it exits, and the directory is not
  made (a scenario);
- a hello of any version but this one's is refused, for the side that dials and the side that is
  dialled. The cleanup brings that test, and PR 10 raises the number under it, in Rust and in Go.

**The other checks:**

- **Property and model tests** move with their code: the store against `ExtentsTrim`, forks against
  `Forks`, the exporter against `Export`. New ones: the flag against a node that looks up every class,
  after any order of class changes; `--single`'s refusals against the one-node binary's.
- **`crates/node/tests/addon.rs`** and the toy addon of `crates/cluster/tests/owned.rs` test the hook.
  They go with it, and what they check of a class's path (it is asked before a batch is stored, and
  for each copy) becomes a test of the extents class itself.
- **`crates/traces`** has a model of its own, `TracesReader`, before its code: the export model's
  rules that change when the writer is a client: floors asked over the wire, from a node that may be
  behind; the exclusive create; the watermark read again after losing; the messages committed before
  the spans. Each has a case that fails.
- **Kani:** `leader0-codec`'s proofs stay. The header that `arena_start` reads and the reader's fork
  event get one each if they have none by then.
- **Shuttle:** the flag is read by appends while the control plane sets it, so it joins
  `model_shuttle`.
- **Scenarios, each with its fault:** three nodes of the release before stopped, started on the one
  binary and given an extents class, with every acknowledged batch still read; the same back again;
  a node of the release before started beside them, with the class (it does not start) and without
  (its peers refuse it, and their logs name both versions); a node killed while a session is
  written, and every event of the session rebuilt after; a fork whose node is killed half way,
  retried; `serve --single` over the directory of 0.9.0's `leader0-node-community`; `export-traces`
  killed between its files and their commit, and over a table that a node made.

## Order

Sizes are lines written or changed by hand, tests included, without moved lines: S under 300, M to
1,000, L more. All are *estimates*.

| PR | Title | Size | Moved | After |
|---|---|---|---|---|
| | **Move 2** | | | |
| 1 | `build: drop the node from the adapters that only test with it` (`otlp`, `durable`, `agents`) | S | | |
| 2 | `refactor(wire): move the keys and their comparison out of the node` | S | 150 | |
| 3 | `refactor(wire): move what a server of the protocol checks out of the node` | M | 900 | 2 |
| 4 | `test(testkit): start a node process for a test`, used by `kafka` and `router` | M | | |
| 5 | `test(gateway): run the doors' tests against a node process` (the gateway and its products) | L | | 4 |
| 6 | `feat(gateway-community): start the dev node as a process` | M | | 4 |
| 7 | `ci: refuse an adapter that links the node` | S | | 1, 3, 5, 6 |
| | **Move 1** | | | |
| 8 | `build(release): publish the trace codec's crate` | S | | the cleanup |
| 9 | `refactor(wire,client): move extents, forks and the agent features into the published crates` | M | 1,900 | 3, 8 |
| 10 | `feat(node): serve extents, event reads and forks in every build` | L | 3,500 | 7, 9 |
| 11 | `refactor(export): take the table's writer out of the node`, in two: the trait it asks the node through, then the move | L | 8,000 | |
| 12 | `test(models): the traces table's writer as a client` | M | | |
| 13 | `feat(traces): write the traces table beside the gateway`, and take the kind out of the node | L | 1,700 | 10, 11, 12 |
| 14 | `feat(cluster): serve --single`, and one binary in a release | M | | 10, 13 |
| 15 | `refactor(node): remove the addon hook` and the empty crates | M | | 13, 14 |
| 16 | `test(acceptance): one suite for the node, one for the gateway` | M | 7,700 | 15 |

- After PR 10 the hook has one member left, the exporter's type. `leader0-node-single-agents` is then
  the one binary plus `otel_traces`, until PR 13.
- **Until PR 10**, `dev` and the testkit start `leader0-node-single-agents`, since their streams need
  an extents class. The name is in one place, and PR 10 changes it to `leader0-node`.
- **PR 8 comes before PR 9**: `release.yml` packages `leader0-wire` and `leader0-client` on each pull
  request, and a dependency on a crate with no version fails there. PR 8 gives the codec its place in
  `release.yml`, in `scripts/release.sh` and in what the publishing job may publish.
- **PR 10 also changes `no-agents.feature`**, whose build without agents was `leader0-node`, to the
  previous release's binary.
- **`dev` between PR 10 and PR 14** runs `leader0-node serve`, and then `--single`. PR 14 has a scenario
  that opens a directory of the first with the second.
- **The cleanup** is a pull request of its own, outside this plan: no backward compatibility is kept
  before v1.0 (the owner, 2026-12-23), so a node takes one peer protocol, its own. Move 1 starts
  after it.
- PRs 1, 2, 4, 11 and 12 can start at once.
- **One release has PRs 9 to 15 together.** A release with PR 10 and without PR 14 would ship two
  binaries with one engine. Move 2 may be in it or before it.

### With the open pull requests and the other plans

| Open work | Here |
|---|---|
| #119 (OTLP conventions, the traces' columns) | lands before 13, which moves the file it changes |
| #123, #165 (dedup ids, the window after a restart) | land before 11: they change `export.rs` and its ids |
| #158 (the export's expiry tests) | the same |
| #146 (a batch metered once at the gateway) | lands before 3 and 5 |
| #139, #143, #151 (`control.rs`: suspended prefixes, placement groups, suspended tenants) | land before 15, which takes a parameter out of the same types; no format is shared |
| #42 (an owner's claim of a written stream) | touches `owner.rs`; before 10 or after, not during |
| #126 (LangGraph for TypeScript) | independent |
| [node-scale-up.md](node-scale-up.md) PRs 2 and 4 (retention's floors and shares) | change `fit`, where `Addon::cut` is called. Whichever is second is rebased. A share must count a chain whole, since `cut_arenas` drops whole chains: that plan's PR 2 needs an extents row in its model. |
| its PR 3 (a segment dropped from the middle) | a dropped segment must hold no root that a later batch needs. Its rule "batches the node may let go of" has to ask `cut_arenas`' question. |
| its PR 7 and 8 (the append path's locks) | PR 10's flag is read before those locks, so they do not meet |
| its PR 12 (JSON batches dropped, a fork's batch of 4 MiB) | changes `fork.rs`, which PR 10 here moves; land it after |
| [scale-out.md](scale-out.md) | none of its rules looks at a class; placement groups place an extents stream as any other |

## The Enterprise edition

It is built from these crates and pins one commit of this repository. A hook that changes, changes
here first, and then its pin moves.

- **Move 2:** it uses the moved types by their old paths. Its pin moves past PRs 2 and 3 together
  with its new `use` lines; nothing else changes for it. It adds its own admission to the gateway
  through `gateway::admit::Admit`, which does not change.
- **Move 1:** its tenancy loses `type Addon`, and `LocalNode` and `Exporter` lose their parameters.
  That is a compile error with one obvious fix in each place, so there is no shim. It pairs its tenancy
  with the agents' build by default already, so what it serves does not change. PR 15 is one commit
  that it takes at once.
- **Its own build without the agents' features** no longer exists after PR 15. The control-plane rule
  that such a build stops at a tenant with an extents class goes with it.
- **The traces table of a tenant** was written by the nodes. It becomes a `crates/traces` reader for
  each tenant's prefix, started by its gateway as the trace router is. A tenant's delete empties its
  table today through the exporter's route; the reader needs the same answer from its admission
  (question 5).
- **What sets it apart** is no longer that it has forks and extents. That is the owner's decision; it
  has no technical consequence here.

## Risks

- **Every user's append path runs code that few used.** The flag keeps a node with no extents class off
  it. PR 10 is where the perf gate matters.
- **A larger surface in the released node.** An event read and a fork do more work for one request
  than other requests do. PR 10 goes through each bound a request is held to for both, and adds a
  `@memory` scenario.
- **PR 11 moves 8,000 lines under a finished feature.** It changes no behaviour and is reviewed as a
  move. The table readers in the suite (DuckDB, Polars, Iceberg's) are what would notice.
- **A cluster is down while it is upgraded**, until v1.0. That is the owner's choice; the runbook
  says it first.
- **Nodes with different extents classes** in their configs: the one without cuts chains that the others
  keep. Only the runbook prevents it (question 7), and every released node can now be given a class.
- **Tests against a process** can be flaky where tests in a process were not: ports, slow starts, a
  binary that is out of date. PR 4 converts two small crates first and runs them 200 times before PR 5
  starts.
- **`leader0-wire`'s public API grows.** If someone builds on `serve`, its changes break them. Its docs
  say that it is the servers' half.
- **mimalloc in `--single`** may break a memory bound. It is measured before the one-node binary goes.

## Questions for the owner

The plan assumes the answer given.

1. **Does the traces table move to a reader beside the gateway (A), or become a table described in the
   node's config (B)?** Assumed: A.
2. **Is `serve --single` enough, with no `leader0-edge` binary?** Assumed: yes. An edge user's binary
   grows by about 7 MB.
3. **May the one-node binary's name go with no alias?** Assumed: yes. The next release changes
   `leader0-node-community` in any case, so users edit that line once.
4. **May `leader0-codec` be published on crates.io as a crate of its own?** Assumed: yes. Otherwise its
   source goes into `leader0-wire`, and the C ABI for the other SDKs is built from there.
5. **Who tells the traces reader that a tenant was deleted?** Assumed: the gateway that starts it,
   through its admission; alone, it asks each stream's delete floor.
6. **Do the server-side types belong in the published `leader0-wire`, behind a feature?** Assumed:
   yes, as decided. The alternative is an unpublished crate.
7. **Should nodes refuse each other when their configs have different extents classes?** Assumed:
   no, the runbook says that they must agree. A field in the hello could carry a digest of them, and
   a node could refuse, or only log, a peer whose digest differs.
