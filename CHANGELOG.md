# Changelog

Every release of Leader0: the node (Core and Community), its images and binaries, and the SDKs,
all at one version. A release's full notes are [docs/releases/](docs/releases/), and its GitHub
release; how one is cut is [docs/RELEASING.md](docs/RELEASING.md).

## [Unreleased]

- The trace router counts a delivered batch whose commit's answer is lost, in `leader0_router_spans_total` and in
  what a gateway's `Delivered` hook is told. Before, if the commit had landed, the batch was in neither.
- With the new `replace_voters_after_ms` set, the control plane's leader replaces a voter that has not answered
  for that long, or that the operator's list leaves out, with a learner. Before, an operator ran
  `leader0-node voters --replace`, and another voter down meanwhile stopped the control plane.
  Unset (the default), nothing changes.

- The gateway's OTLP door fills `conversationId`, `operationName`, `requestModel`,
  `inputTokens` and `outputTokens` (the `otel_traces` table's columns) from LangSmith's,
  OpenInference's and Traceloop's attributes too, and files a record by their session ids
  ([docs/OTLP.md](docs/OTLP.md)). A span or log record of Claude Code's `session.id` now has a
  `conversationId`. A log record of no conversation and no trace, refused before, is stored in
  `<prefix>/services/<service.name>`.

- A cluster has up to 128 nodes, of any ids below 2^31; it had 32, of ids 0 to 31. The
  tests run one of 40. `leader0-node init --nodes N` writes the configs, and a node refuses more by
  name. Upgrade every node to this release before you give the cluster a list of more than 32 nodes
  or with an id past 31: a node of the release before refuses it. To roll back, first give the
  cluster a list within the old limits and wait until every node has settled under it: until then a
  node that still keeps a list with an id past 31 writes its record of the list in format 6, which
  the release before refuses at its start. A stream has at most 64 copies, one a failure domain; a
  list of more domains than that whose rules ask for more copies is refused.

- An event of several chunks (`Producer::set_chunked`, Rust SDK) with a dedup id is one event to the
  nodes' dedup: stored whole or a duplicate, and one that spans batches (one over 1 MiB always does)
  is read whole once acknowledged. No wire or file format changes, and readers of the release before
  read these events (after a duplicate their position may stay at its start until its writer's next
  event). An event that spans batches takes one round trip more: its end is sent once everything
  before it is acknowledged. Events without an id are sent as before. A reader of parts
  (`set_deltas`) gets a duplicate's parts, then an `ABORT`. After an append refused inside an event
  the producer drops the rest of it: send it again, as its error says. SDKs of this release and of
  the one before do not know each other's ids of such events: one sent by both within the dedup
  window is stored twice.

- A Rust reader with a dedup window that starts past events no longer waits for repair behind a node
  that misses a batch in the middle: it reads its window back from the next node that has it all.

- A node that does not answer (frozen, or cut off with its connections open) no longer stalls a
  tenant's appends, reads and live feeds through the gateway's frames door. The gateway waited for
  that node as long as the tenant's SDK waits for the gateway, on every retry, so no append to a
  stream whose first node it was ever succeeded. It now asks the next node within that wait. A
  commit of a reader's position still goes to one node at a time: the first after a node freezes
  may time out, the ones after it do not. So does a delete, which may time out for as long as the
  node is frozen (its outcome is then unknown): the node that takes it asks the others.

- The model proxy ends a client's answer only once the call's recording holds its `end`: a
  session exported right after a call could miss it (docs/PROXY.md). The answer's bytes come as
  they did; its last chunk now waits for the appends still on their way.

- **Breaking, on the wire:** an acknowledgement names the nodes that hold a batch by id, not as a
  32-bit mask (peer protocol 12), so it can name node 32 and over. In the Rust SDK `Ack::nodes` is a
  `Vec<u32>`; `leader0-node demo` prints `nodes [0, 1]`, not `nodes 0b11`. Upgrade nodes and
  clients in any order: a node or a gateway answers a client of the release before in the old layout
  (which leaves out a node of 32 and over, and still counts its copy), and every SDK of this release
  reads both.

- The OTLP door counts what a protobuf request decodes to in the door's room (`inflight_bytes`): a
  request that finds no room for it is told to come back (503), and one that decodes to more than
  the whole room is refused (413). When one stream of a batch refuses its spans for good (it has an
  owner, or the tenant is at its quota), the batch's other spans are stored and the answer is a
  partial success; before, it was 503 or the quota's refusal for the whole batch.

- The trace router sends a batch 20 times by default (`max_attempts`), over 5 to 11 minutes,
  before it dead-letters it; before, 8 times over about 13 seconds. An event that does not decode
  is dead-lettered alone, not with its batch, and a lease on a stream that was deleted once is
  taken over after one lease time, not two.

- A batch sent again after its answer was lost is answered `Duplicate` (stored, as durably as `Ok`
  says), where a node said `Ok`: every SDK has always taken both as stored. The gateway's frames door
  counts only `Ok` as appended in what a tenant used, so a batch its SDK sends again is counted once. One that
  was first stored by an attempt whose outcome was unknown may not be counted at all
  (docs/ARCHITECTURE.md has the exceptions).

- A Durable Streams `PUT` counts against its tenant's rate as every other claim of a stream does
  (64 KiB beside its body's bytes, a fork's too, and one of a stream that is there). A request with
  no body and no `Content-Length` is no longer charged the most a body may be.

- A Durable Streams fork (`Stream-Forked-From`) at its source's end holds every message the source
  was acknowledged, whichever gateway stored it. Before, a gateway that held the source from
  earlier forked it without what was stored through another since. A fork asked just after an
  append is taken; before, it could be refused with "Stream-Fork-Offset is past the stream's end"
  (400), as the node had not heard yet that the append was acknowledged. A node still behind is
  503: ask again.

- The MCP and A2A doors hold a request's room (`inflight_bytes`) until the message, update or
  task it carries is stored, not until it is parsed, and its write takes no more beside it.
  An A2A send that waits, and a stream, no longer hold their message and task as parsed values
  while they last (8 waits of 420 KB held 1 GB of memory and 3 MB of room).
- A repair pass follows up to 8 peers at once, so a peer that takes requests and answers none no
  longer holds up what the others have. An empty node takes its logs from its peers side by side,
  each log from one of them.
- A node asks its peers which list of nodes they go by naming its own, and a peer that goes by the
  same answers so in place of sending it (`leader0_lists_pulled_total` counts the lists sent). Before,
  every node was sent every peer's whole list each repair pass. A node of the release before answers
  its list, as before.

- A consumer is no longer told it is caught up without an acknowledged batch while the list of a
  cluster's nodes changes how many nodes a stream is on: it waits until the nodes have settled. A node
  that heard no peer since it started no longer says where a stream is.

- `leader0-node place` refuses a list that takes out a node that does not answer together with
  another, which could lose acknowledged events: take the silent node out alone, first. `--force`
  gives the list anyway (docs/runbooks/replace-a-node.md).

- The model proxy records a call's path without the keys in its query (`?key=`): their values are
  `REDACTED` in the session's stream (docs/PROXY.md). A recording made before still holds them:
  delete the streams of sessions whose calls carried a key so, or replace the key.

- The Rust client waits for good when it is given `Duration::MAX` (`connect_with_timeout`,
  `set_append_deadline`). Before, its first request or append panicked.

- The node's release tarballs and images hold `THIRD-PARTY.txt`, the licence and notice files of
  the crates built into `leader0-node` and `leader0-node-single`
  (in the images, under `/usr/share/doc/leader0/`).
- The export's dedup window is rebuilt after a restart from the node's own disk, and no longer by
  reading the table's Parquet files back: the ids exported are listed in `streams.redb`, and read
  from the node's log where the list is short of the table (a disk lost, an export that moved to
  another node, the first start of this release). A node says at its start which exported streams
  keep their log for less than the window: a copy of an event may be in their tables twice then.
- The control plane takes a vote, a leader's entries and a snapshot only from the node they name.
  Before, any peer could stand for election, or lead, in another's name. (Which node a peer is, is
  still what it says as it connects with the peers' token.)
- A restarted `leader0-node-single` reads back the ids of every batch its log retains from within
  `dedup_window_ms` (up to the caps, `dedup_max_entries` and `dedup_max_total_entries`), wherever
  in the log a delete's or a retention pass's copies of older batches lie.

- An owned stream whose copies are lowered from 5 to 3 (or 5 to 2, 3 to 1) keeps every event its last
  owner had acknowledged. Before, the nodes that stay could settle without that owner's log, when it
  was on the nodes the list left out and few of the others, and the next owner numbered over its
  events. A node now settles only once half of the stream's earlier nodes or more have answered
  (docs/runbooks/replace-a-node.md, 6). Upgrade every node before lowering a stream's copies.
  And a node a stream moves to is handed its checkpoint: before, the next owner of a stream whose
  every node was replaced while none held it was handed none.

- A cluster's nodes that settled under a list without a node it left out while that node was down
  promise no claim of a stream it may hold a plain writer's batch of, until it is back
  (`leader0_settled_without{node}`, docs/runbooks/replace-a-node.md). Before, an owner could claim
  the stream beside an acknowledged batch. While a node records such a one, its record of the
  list (in `streams.redb`) is of format 5, which the release before refuses by name: wait for the metric to go before a rollback.

- A control-plane voter started on an empty directory waits for a majority of each voter set the
  other nodes name before it takes a leader's word, and its log says for which nodes, each minute. Before, half
  of them was enough, and it could help a deposed leader commit over a newer one's entries.

- An owner's append that every node left in the list refused is answered as refused, not with an
  unknown outcome, when a node of the stream has left the cluster.

- The agents' features are here, built from source: `leader0-node-single-agents`
  (`crates/node-agents`) and, for several nodes, `leader0-node-core-agents` (`leader0-cluster`'s
  feature `agents`), a node with a stream class for agent sessions (`extents`: each request
  of a session stored as what it adds to the one before it), a read of one such event rebuilt,
  forks of owned streams (`fork(A, at, B)`), and the export of sessions as their requests and of
  OpenTelemetry spans as a table; the Rust SDK's agent features (`clients/rust-agents`:
  mailboxes, request and reply, sessions, checkpoints, appendable messages, forks); and the trace
  codec (`clients/codec`). `leader0-node` is unchanged: it refuses each by name.
- The gateway is here, built from source: `leader0-gateway-community` (`crates/gateway`,
  `crates/gateway-community`), a door to a node for clients with no SDK. Over HTTP it appends,
  reads and tails streams, owns and forks them, commits positions, and gives read-only links,
  digests and exports of a stream. Above streams it serves Durable Streams, OTLP/HTTP traces and
  logs, a recording proxy to model providers, MCP (with tasks) and A2A. `leader0-gateway-community
  dev` runs a node and the door in one process with no config. `leader0` (`crates/cli`) is the
  same door from a shell. The agent trace router (`crates/router`) is a library here: this gateway
  refuses a config with a `router` section. A stream's digest is of version 1, which its separators
  name (`leader0-chain-v1`, `leader0-digest-v1`): one made with others is refused.

- The Python and TypeScript SDKs hold a session store for the Claude Agent SDK
  (`Leader0SessionStore` of `leader0_client.claude_agent_sdk` and of
  `@aperiodic-io/leader0-client/claude-agent-sdk`, docs/CLAUDE-AGENT-SDK.md): a session begun on one
  machine is resumed on another, by either, from streams of the gateway.
- The gateway's Durable Streams door answers a program that keeps its state in a stream
  (docs/DURABLE-STREAMS.md): `Stream-Expected-Offset` on an append stores it only if the stream still
  ends there (409 with `Stream-Next-Offset` if not), `?message=` and `?last=` read by message number,
  and HEAD says how many messages there are. A gateway that takes a long stream over reads it from
  a checkpoint, which it writes in the stream's log, and no longer from its start. Retention
  keeps a stream from its last checkpoint on, and the door serves what is kept (410 for what is
  not); before, a stream that retention had trimmed was 404.

- The Python and TypeScript SDKs hold a LangGraph checkpointer (`Leader0Saver` of
  `leader0_client.langgraph` and of `@aperiodic-io/leader0-client/langgraph`, docs/LANGGRAPH.md): a
  thread's checkpoints in a stream of the gateway, resumed by any process, and, if it is `exclusive`,
  one run of a thread at a time.

- The SDKs' packages carry the trace codec, for the encoders of their gateway clients: the npm
  package, and the Python wheel for Linux x86_64 with glibc 2.34 or newer. Elsewhere
  the Python package has everything else, and encodes where `LEADER0_CODEC` names the library.

- A Delta export goes on when local retention trims a writer's log past sequence `i64::MAX` (a Delta
  long): that log is held there with a warning. Before, every export pass failed after it had written
  its Parquet files, and no stream of the table was exported.

- A node with no cluster (`leader0-node-single`) runs an owned stream's owner on its own copy of the
  stream, with no multi-node coordinator: the answers an owner's client sees are the same.

- A node whose copy record of an owned stream in `streams.redb` does not read refuses to start, naming
  the stream: it no longer starts without that stream's fence (which let a plain writer's batch in on
  an owned stream). Replace the node empty, or restore its data directory. A record of version 1 or 2
  (written by a release older than the one before this), refused by name before at the stream's first use, is refused at the
  start the same way.

- The one-node binary `leader0-node-community` is now `leader0-node-single`: anything that builds or runs it by name
  (`cargo build --bin`, the release tarballs, `LEADER0_NODE_BIN`) must switch.

- The Community image `ghcr.io/aperiodic-io/leader0-community` is no longer published (the 0.9.0 tags stay).
  Run one node from `ghcr.io/aperiodic-io/leader0` with a one-node config (`leader0-node init --nodes 1`).

- `leader0-node demo` waits for the copies the SDKs' producers do, two or fewer on a smaller cluster,
  unless `--copies` says otherwise: on one node it no longer has its appends refused.

- Every SDK's producer refused by a node's fence (ack `Rejected`) goes on past the newest epoch
  of its writer that the stream's nodes name (`Control::Ends`), not at its clock alone: a
  producer of the same writer name whose clock ran ahead no longer shuts the others out until
  their clocks catch up. The Python SDK's epochs are taken under a lock.

- The export's Delta reader now accepts what Delta Kernel and delta-rs write: checkpoint rows in any
  order and a commit with `commitInfo` and no trailing newline. It refuses, by name, what it
  cannot apply: UUID and multi-part checkpoints it would need, `delta.appendOnly`, table
  features, deletion vectors, unknown actions or fields and a key given twice in a line. Add
  paths use Hadoop URI encoding.

- Export format choice (`export.format`): `delta` (the default) or `iceberg`, an Apache Iceberg v2
  table (metadata JSON, Avro manifests, typed scalar columns, identity partitions, dedup,
  deletes, retention, compaction) that DuckDB's `iceberg_scan` reads. A table's format is fixed:
  a table root of the other format is refused. `export.format = "parquet"` is refused at config
  load. See `docs/EXPORT-FORMATS.md`.

- Every SDK's `own` claims again, once, past the fence of a node that refused its claim `Fenced`
  (an owner whose clock ran ahead fenced the nodes before it): the later claim takes the stream
  over whatever the clocks say, as any takeover does, and a second refusal is the answer. Two
  owners that claim at about the same moment can fence each other once each: an application that
  claims again on every fence takes turns, so it re-claims on `Reclaim` only.

- A node's checkpoint no longer undoes a later one. Two could be under way at once in a cluster (a
  retention pass's, and one as streams move between nodes), and the older one, written last, put
  back what the other had saved: after a restart the node had forgotten what a stream's owner had
  told it, or what retention dropped.

## [0.9.0] - 2026-12-15

The first public release ([notes](docs/releases/0.9.0.md)).

### Published

- Node images `ghcr.io/aperiodic-io/leader0` (Core) and `ghcr.io/aperiodic-io/leader0-community`
  (Community), linux/amd64 and linux/arm64, tagged `0.9.0`, `0.9` and `latest`.
- `leader0-node` and `leader0-node-community` for Linux x86_64 and aarch64, as tarballs on the
  GitHub release with `SHA256SUMS`.
- SDKs: `leader0-client` and `leader0-wire` (crates.io), `github.com/aperiodic-io/leader0/clients/go`
  (`clients/go/v0.9.0`), `leader0-client` (PyPI), and the C
  and C++ clients as source tarballs on the GitHub release (`leader0-client-c-0.9.0.tar.gz`,
  `leader0-client-cpp-0.9.0.tar.gz`). Every SDK is named `leader0-client`.
- Not published: the TypeScript client (`@aperiodic-io/leader0-client`) goes to npm in a later
  release; 0.9.0's is built from `clients/typescript`.

### Added

- `leader0-node --version` and `leader0-node-community --version` print the binary's name and its
  release.
- The release workflow (`.github/workflows/release.yml`): every artifact above built and checked
  on every pull request (dry run), and published from a `v*` tag.
- The C and C++ builds leave their tests off when the tests are not there (a release tarball).
- `cut-release.yml`: a release dispatched from main (Actions, Run workflow): the version bumped
  (patch, minor, major, or none for the one on main), the tags created and the release published,
  with no tag pushed by hand.
- Repair metrics: `leader0_repair_pass_seconds`, `leader0_peer_requests_total{kind}`,
  `leader0_inventory_frontiers_total` and `leader0_inventory_frontiers_dropped_total`.

### Changed

- Every SDK is named `leader0-client`: the Python package `leader0-client` (import
  `leader0_client`, in `clients/python`), the npm package `@aperiodic-io/leader0-client` (in
  `clients/typescript`), and the C and C++ libraries and pkg-config modules `leader0-client` and
  `leader0-client++` (headers `leader0.h`, `leader0.hpp` unchanged). None was released under its
  earlier name (`leader0-native`, `libleader0`).
- The Rust SDK's `testkit::IMAGE` is the release's Core image (`ghcr.io/aperiodic-io/leader0:0.9.0`),
  not a commit of a private build.
- Every crate, SDK and version macro is at 0.9.0 (was 0.1.0, unreleased).
- Repair's inventory request carries the asking node's current and unsettled placement lists
  (an optional `placement` field, its own format 1; the PCI1 answer is unchanged). A peer that
  resolves every list leaves out the logs of streams none of them places on the asker; reader
  positions and deletes still reach every node. Older peers ignore the field.

### Fixed

- A repair page answered under a placement list replaced meanwhile at the same version no longer
  saves its cursor past a batch the new list gives the node.

[0.9.0]: https://github.com/aperiodic-io/leader0/releases/tag/v0.9.0
