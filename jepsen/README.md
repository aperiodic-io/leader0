# Jepsen tests for Leader0

[Jepsen](https://github.com/jepsen-io/jepsen) (0.3.16) and its [Elle](https://github.com/jepsen-io/elle)
checker against a real cluster of Leader0 nodes under faults: a control node and five or more
nodes in Docker, each node built from this checkout. It sits outside the Cargo workspace, which
still needs no external system library. CI runs it on demand
(`.github/workflows/jepsen.yml`), not on a schedule. It is never a pull request's gate.

## Running it

You need Docker (with privileged containers), a Rust toolchain, and git. The JVM and Leiningen
run in the control container.

```bash
jepsen/run.sh build              # both node builds, the sidecar, LazyFS, the two images
jepsen/run.sh up 5               # the control container and n1..n5
jepsen/run.sh test --workload append --nemesis partition,kill --time-limit 300
jepsen/run.sh test --workload set --nemesis kill --durability cache
jepsen/run.sh suite --time-limit 300                  # the standard matrix (below)
jepsen/run.sh suite --suite-workloads owned,dedup     # its rows for two workloads
jepsen/run.sh check                                  # the checkers' own tests (CI runs them first)
jepsen/run.sh down
```

Results go to `jepsen/store/<test>/<time>/` (`store/latest` is the last run). `lein run test
--help` in the control container lists every option. These are the options you will use most:

| Option | Default | |
|---|---|---|
| `--workload` | `append` | `append`, `set`, `order`, `dedup`, `owned`, `cursor` |
| `--nemesis` | none | comma-separated faults, `all` or `none` |
| `--durability` | `fsync` | `fsync` (`flush_delay_ms` 0) or `cache` (write caching, `--flush-delay-ms`, 100) |
| `--build` | `leader0` | `leader0` (Leader0's build, the design notes §4.2) or `full` |
| `--lose` | `all` / `one` | killed nodes that lose their un-fsynced writes (LazyFS): `all`, `one` or `none` |
| `--[no-]lazyfs` | on | data directories on LazyFS |
| `--time-limit`, `--concurrency`, `--rate` | 60 s, 5, 50/s | |
| `--nemesis-interval` | 10 s | the time between faults (a pause lasts that long) |
| `--schedule` | `all` | `all`: every chosen fault at once; `shifting`: a changing subset |
| `--clock-skew-s` | 300 | how far a node's clock moves |
| `--client-skew-s` | the workload's: 60 for `cursor`, else 0 | each sidecar's clock offset (its producers' and owners' epochs) |
| `--op-timeout-ms` | 10000 | an operation's deadline in the sidecar |

The number of nodes is the number `up` started (`jepsen/nodes`). Use five or more, so that
majority/minority partitions and isolating one node mean different things from a stream's three
nodes.

**In CI**, go to Actions, then jepsen, then Run workflow. In `test` mode, choose the workload,
the faults, the time limit, the number of nodes, the durability mode, the concurrency, the build
and the ref. In `suite` mode, the standard matrix runs with one job per workload. Adding the
`jepsen` label to a pull request runs the suite on its head. There is no artifact (the repository's artifact quota ran out), so each job keeps what
`jepsen/run.sh report` writes (`src/jepsen/leader0/report.clj`). The run's summary gets a table per
test of the workload's checkers and any other that is not valid, each `:valid?` with the count of
each anomaly it names. For a test that is not valid, the job's log gets its `results.edn`, Elle's
explanations, the history's lines around each anomaly (by its rarest values; a long line is cut
around the value, and a marker line shows where the final heal was, so the reads after it are the
final ones), the last 300 lines of
`jepsen.log` and the last 200 of each node's log, each in a group, capped. The job fails if any test
is invalid.

## The cluster

`jepsen/docker/`: `node.Dockerfile` is Debian with sshd, iptables, libfaketime and LazyFS
(0.3.0, the commit `jepsen.lazyfs` pins, plus a `statfs` patch, below). It also holds both node
binaries, `leader0-node-leader0` and `leader0-node-full`. `control.Dockerfile` has the JDK,
Leiningen and Jepsen's plotting tools. The suite and the sidecar are the checkout, mounted at
`/jepsen`. `run.sh up` writes `compose.yml` for N nodes. Each node's `/var/lib/leader0` is a tmpfs
of its own (`JEPSEN_DISK_MB`, 2 GiB; CI 512 MiB: it is held in memory, as is the control JVM, `JEPSEN_HEAP`, 6g; CI 3g), which the disk-full fault fills, and the data directory
is LazyFS mounted on it.

Every node runs `leader0-node serve` with a config Jepsen writes (`db.clj`). Every other node is
a peer, each in its own failure domain, with `target_copies` 3, an RPC timeout of 500 ms,
repair every second, 16 MiB segments, a dedup window of 6 h (longer than any run, so a resend
is always inside it), and `flush_delay_ms` as the durability mode says.

**LazyFS's `statfs`.** LazyFS 0.3.0 does not implement `statfs`, so a volume on it reports 0
bytes. The node's write gate then sees a full disk and refuses every append, for good.
`docker/lazyfs-statfs.patch` passes `statfs` through to the backing directory.

## The client

Jepsen's client is a **sidecar** (`jepsen/sidecar`), a small Rust program on the Rust SDK
(`clients/rust`, Leader0's build). The Clojure client drives it over stdin and
stdout, one JSON request per line, with one sidecar process per Jepsen worker. Because it is
the SDK itself, each operation's outcome is classified exactly as an application sees it:

| The SDK says | History |
|---|---|
| `Ok` (an append durable on its copies; an owner's append on a majority) | `:ok` |
| `Error::append_refused`: nothing stored, or stored past a gap no reader passes | `:fail` |
| `Error::outcome_unknown` ("outcome unknown, not sent again") | `:info` |
| `Error::still_in_flight`, until the operation's deadline. The sidecar syncs again until then, and at the deadline it drops the producer, so nothing that producer held is sent again | `:info` |
| any other append error (a panicked task, an old protocol) | `:info` |
| an owner's `Refused` (fenced, deleted, malformed) | `:fail` |
| any other owner error (the owner is poisoned) | `:info` |
| a read, a position lookup or a poll that errs | `:fail` (it changed nothing) |
| a commit that errs | `:info` |
| no answer within the deadline plus 5 s (the sidecar is killed) | `:info`, or `:fail` for a read |

The other clients were considered and not chosen:

- **A JVM encoder of the native protocol.** It would mean re-implementing the producer's
  retry, epoch and outcome rules, which is exactly where misclassification would creep in.

## Workloads

Each workload checks what Leader0 claims (docs/ARCHITECTURE.md "Guarantees", the SDK
READMEs, AGENTS.md's invariants), and no more. Order is per writer log. Reads merge a stream's
writer logs by event time, and a read on one node covers what that node holds, so
cross-node reads may be stale by design. After the main phase, every fault is healed, the
cluster gets `--quiesce-s` (20 s) to repair, and then the final reads run.

**The claims checked**, each with where Leader0 makes it, so a failure maps to a broken promise:

| Claim | Source | Checked by |
|---|---|---|
| An acknowledged batch is durable on its copies (under write caching: written on `target_copies` nodes, durable while the replicas survive) | AGENTS.md "Ack means durable"; docs/ARCHITECTURE.md "Guarantees" | every workload's final reads (`:lost`, `:acked-missing`) |
| A refused append stores nothing a reader reads; its later batches in the epoch lie past a gap no reader passes | clients/rust/README.md "When an append fails"; `Error::append_refused` | `:refused-but-read`, `:refused-attempt-read`, Elle's G1a |
| An outcome unknown may be read once or never | clients/rust/README.md "When an append fails" | not refuted by any check (`:info` binds nothing) |
| Per writer log, order is sequence order, dense from 0 within an epoch; a cursor stops at a gap | docs/ARCHITECTURE.md "Guarantees" | Elle (serializable, keys = writer logs), `:writer-log` |
| A consumer reads a node's batches in that node's order (arrival), each writer log in sequence | `Store::read_cursor` (crates/node/src/store/read.rs) | per writer log: `:writer-log`; a consumer's reads out of event-time order are counted (`:not-in-event-time-order`), not checked |
| The event-time snapshot read (`Control::Read`, `leader0-node read`) orders a stream by `(event_time, writer, epoch, seq)`, so every node with the same content returns the same order, and every stream node converges to the union of its copies | `Store::read`; docs/ARCHITECTURE.md "Data model", "Guarantees" | `set`, `order`: final snapshot reads from every node: `:snapshot-order` (each in that order), `:snapshots-disagree` (after repair, every node's the same as far as both go) |
| A byte-identical retry at a batch's identity `(stream, writer, epoch, first_seq)` is a duplicate; any other overlap is a conflict | AGENTS.md "Batch identity"; docs/ARCHITECTURE.md "Data model" | `dedup`: `:attempt-stored-twice`, `:conflict-acked`, `:conflict-read` |
| A dedup id is delivered once by a consumer within the window, across failovers and restarts | clients/rust/README.md "No duplicates" | `dedup`: `:duplicated` (consumer reads) |
| A refused event resent under its old dedup id is read once, except a writer refused for good | spec/README.md "Dedup past a gap"; an earlier change | `dedup`: `:lost`, with `:lost-726-ceiling` apart |
| An owned stream is dense; an acknowledged append is read at its number; a refused one never; a superseded owner's events never follow a newer one's | clients/rust/src/owned.rs (`Owner::append`); the design notes; the `OwnedStreams` model's `NoLostAck`, `ReadsOnlyLog` | `owned`: every check |
| A committed position is durable once acknowledged and a consumer resumes from it; a read on another node a moment later may be the one before | docs/ARCHITECTURE.md "A stream's nodes" (`__positions`) | `cursor`: `:skips`, `:final-behind-commit` (stale resumes counted) |
| A read covers what its node holds: cross-node reads may be stale; there is no total order across writers | docs/ARCHITECTURE.md "Guarantees" (what is traded away) | not checked; Elle at strict-serializable reports it |

| Workload | Operations | Checked (invalid if broken) | Reported only |
|---|---|---|---|
| `append` | Elle list-append. Key k is writer `k<k>` of stream `la/<k div 4>`, appended by one worker at a time, which moves to a new key after any append not acknowledged (the writer may go on in a new epoch, and order is per writer log). A read is the stream from its start, filtered to the key's writer | Elle at **serializable**: G0, G1a (a refused append read), G1b, G1c, G2, duplicates, incompatible orders, garbage. Every acknowledged append is in its key's final read (lost appends). Each read's writer log is dense from 0 in every epoch, and the writer's values are in order | Elle at strict-serializable (`elle-strict/`): stale reads across nodes, by design |
| `set` | single-event appends by many writers (one per worker) to 4 streams, values unique; reads without the consumer's dedup | no acknowledged event lost; nothing read that was not sent; nothing read whose append was refused; nothing stored twice; per writer log dense and in order | counts |
| `order` | as `set`, batches of 1 to 8 events | as `set` (order within and across a writer's batches) | |
| `dedup` | events with dedup ids, sent again under the same id by the same feed or a second one (a producer replica); batches resent byte for byte at their identity `(stream, writer, epoch, first_seq)` (`producer_at`); other bytes at a taken identity (a conflict); reads with and without the consumer's dedup | through a consumer: each id read at most once; every acknowledged id read; no refused attempt's payload read; no conflict acknowledged (under write caching or a membership change: reported only); no conflict's bytes in a final read (under a membership change: reported only) | ids the nodes stored twice (a failover may let a second feed's copy in, by design); lost ids that also had a refused attempt (an earlier change's ceiling, below); a conflict's bytes read before healing; a conflict acknowledged under write caching; replay and conflict outcomes |
| `owned` | workers contend for two owned streams (`Client::own`) and append through their `Owner` | the log is dense; an acknowledged append is read at its sequence number; a refused one is never read; no position is acknowledged twice (two owners in one epoch); epochs never go back along the log (a superseded owner's events never follow a newer owner's); every read is a prefix of the final log | |
| `cursor` | producers append to one stream; consumer groups poll, commit and reopen from their committed position | a group never resumes past what it was delivered and committed (a skip loses events); after healing, every group resumes at or past its last acknowledged commit | resumes behind the last acknowledged commit before healing (a node a moment behind may answer, by design) |

**Durability modes.** Under `fsync`, every killed node loses its un-fsynced writes (`--lose
all`), and no acknowledged event may be lost. Under `cache` (write caching), a batch is
acknowledged once it is written on `target_copies` nodes, and durability rests on the replicas
until the deferred fsync (AGENTS.md). So one killed node loses its un-fsynced writes at a time
(`--lose one`), and no acknowledged event may be lost while the replicas survive. Run with
`--durability cache --lose all` and the nemesis `kill` to see the loss that is expected by
design: every copy's unsynced tail lost at once.

With the `disk` fault, kills lose nothing (`--lose none`, logged at the start): on a full disk
LazyFS acknowledges an fsync it cannot write back, so losing its unfsynced bytes would drop
bytes the node was told were durable. Run without LazyFS, the same full disk refuses the write
(ENOSPC), and the node never renames a snapshot it could not write. Kills that lose unfsynced
writes are the runs without `disk`, on a disk with room.

## Nemeses

| Fault | What it does |
|---|---|
| `partition` | iptables between nodes: random halves, a clean majority/minority, one node isolated, a minority third, a bridge, overlapping majorities in a ring, the workload's home nodes isolated (each stream's first node, as the sidecar reports it, where producers send) |
| `kill` | SIGKILL of one node, a minority, a majority or all of them, then a restart. With LazyFS, the `--lose` policy's nodes lose what they had not fsynced |
| `pause` | SIGSTOP of one node, a minority, a majority or all of them, held for the interval (10 s, longer than every timeout), then SIGCONT |
| `clock` | each node's wall clock skewed and jumped by up to `--clock-skew-s`, using libfaketime with an offset file the nemesis rewrites (the monotonic clock is untouched, as an NTP step leaves it). Producers' and owners' epochs come from the client's clock: `--client-skew-s` skews each sidecar's |
| `disk` | the data volume filled until 24, 8, 1 or 0 MiB is free, against the write gate's reserve of two segments (32 MiB), then drained |
| `membership` | the list of nodes shrunk, never below `target_copies`, and grown again with `leader0-node place`, so streams move while clients write. A list refused while the nodes have not settled under the last one waits for the next shrink or grow; the final heal gives its list again until it is taken (failing the test after 3 minutes), so the final reads come after the moves. Owned streams' takeovers are the `owned` workload's |
| `restart` | the whole cluster killed (with `--lose`) and restarted at once |
| `wipe` | one node killed, its data directory emptied (a disk lost for good) and started again, every third interval. Only one node at a time: a wipe is skipped until the node wiped before has caught up from its peers (a repair pass after its start, not its first, that fetched nothing, with every peer linked, read from the node's `/metrics`; a link reads as up from local state, and a pass that cannot reach a peer fetches nothing too). It is asked for by name: `--nemesis all` leaves it out, and it is refused beside `kill`, `restart`, `membership` (which can take a majority of a stream's copies with it: lost tails, moves), `disk`, `pause` and `partition` (a pass that cannot reach a peer fetches nothing, which reads as caught up), so it runs alone or with `clock`. The final heal starts every node and waits for the wiped node to catch up (its heal op throws after 2 minutes, which Jepsen records as a crashed op and the final reads follow; read it in `jepsen.log`) before the final reads |

Faults compose, except `wipe` (above). `--nemesis partition,kill,pause,clock,membership` runs them all at once, and
`--schedule shifting` runs a changing subset at a time. The suite runs each fault alone (`wipe` too) and the
composed set under fsync, plus `kill` and the composed set under write caching.

## Reading a failure

`jepsen/store/<test>/<time>/` holds the following:

- `results.edn`: each checker's verdict. Under `:workload`, each invalid key names a broken
  promise (for example `:lost`, `:refused-but-read`, `:double-acked`) with up to 100 examples.
  For `append`, `:elle` holds Elle's anomalies, and `elle/` holds its explanation of each
  cycle (`elle/G*.txt`) and graphs (`elle/*.svg`), plus `elle/incompatible-order/<key>.html`.
- `:acked {:valid? :unknown}`: the run acknowledged fewer writes than `--min-acked` (10 by
  default), so no other verdict in it means anything: a sidecar that did not start answers
  every op `:info`, and every checker finds nothing to lose. Jepsen exits 2 and the job fails.
- A workload's `:valid? :unknown` with `:unchecked n`: n written keys or streams had no final
  read that succeeded. The cluster did not answer after healing, so nothing was checked.
- `history.edn` and `history.txt`: every operation. Find an example's `:index` here, then read
  the operations around it.
- `timeline.html`: operations per worker over time, with the faults.
- `latency-raw.png`, `rate.png`: throughput and latency, with the faults shaded.
- `n1/ … nN/`: each node's `leader0-node.log`, its `node.json`, and LazyFS's log.
- `jepsen.log`: the run, the nemesis's actions and their results.

## Expected findings (known limits, not bugs)

- **an earlier change's ceiling** (`dedup`). Suppose a writer's event is refused, its id stays stranded past
  the gap, and the writer never sends a newer epoch. Then a second feed's copy dropped against
  that id is never read. Such ids are reported as `:lost-726-ceiling`, not as `:lost`.
- **Stale reads across nodes** (`append`'s `elle-strict`). A read covers what its node holds,
  so a read on a node not yet repaired misses an acknowledged append. Elle at
  strict-serializable reports it. It is informational.
- **Stored twice under a failover** (`dedup`'s `:stored-twice`). Two feeds' copies of one id may
  both be stored when a failover sends them to different nodes. The consumer delivers one.
- **A conflict's bytes read before healing** (`dedup`'s `:conflict-read-before-heal`). A node
  cut off when the original batch was acknowledged lacks its identity, takes the conflict's
  bytes, and serves them until it learns of the original (strict `ReadsAcked` is not built:
  spec/README, "What readers are served"). After healing every node serves the acknowledged
  bytes (`ReadsAckedSettled`), which the final reads check.
- **A conflict acknowledged under write caching** (`dedup`'s `:conflict-acked-copy-lost`).
  `NoConflictingAcks` holds while no node has lost a copy. Under write caching a kill loses a
  copy's unsynced tail, so a second variant may be acknowledged too, and either may settle
. Under fsync it is a bug.
- **A conflict under a membership change** (`dedup`'s `:conflict-moved`, and the acknowledged
  ones in `:conflict-acked-copy-lost`). A stream's new node lacks the identity until it is
  repaired, so a reused identity's other bytes can be acknowledged next to the original and
  settle in its place (`MC_move_conflict`, a known limit: spec/README, "A stream's nodes").
  Under the membership nemesis conflicts are reported, not invalid.
- **Write caching with every copy's tail lost** (`--durability cache --lose all`).
  Acknowledged events are lost by design.

## Not covered, and why

- **fsync failures** (EIO from `fdatasync`) are not injected. That needs a block device that fails
  on demand (dm-flakey). `crates/storage/tests/log.rs` covers it in-process, and the harness
  README says the same.
- **Torn and corrupted writes.** LazyFS here loses whole un-fsynced writes. Its torn-write faults
  and Jepsen's file-corruption nemesis are not used. Bit rot is covered by the storage crate's
  Kani proofs and fuzz targets.
- **Packet-level faults** (delay, loss, duplication through tc/netem) are not used: partitions,
  pauses and kills cover lost and late messages.
- **Clients' own clocks** are skewed (`--client-skew-s`), but not jumped mid-run.
- **The control plane's replacement of an unreachable node** (`replace_after_ms`) is not
  exercised. Membership changes go by `leader0-node place`.
- **Tenants, keys and quotas** are not exercised. A key revoked mid-flight, which is the other
  way an append is refused, is covered by `features/control.feature`.
- **The Go client** is not exercised. Its outcome rules are the Rust SDK's (`clients/go`,
  README "When an append fails").
- **The sidecar on pull requests.** `jepsen/` runs no job of ci.yml, so an SDK change that
  breaks the sidecar's build shows up at the next Jepsen run, not on the pull request.
- **Linearizability across writers** is not claimed, so it is not checked. Order is per writer
  log, and a stream's logs are merged by event time.
