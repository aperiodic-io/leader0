# Leader0 TypeScript client (native protocol)

A TypeScript client for Leader0's native protocol: the same binary wire, batches and retry rules
as the [Rust](../rust/README.md), [Go](../go/README.md) and [C](../c/README.md) clients, spoken
over TCP or TLS to every node of one cluster. It does not use the HTTP door. It is pure
TypeScript on Node's `net`, `tls` and `zlib`: no native addon, no runtime dependency. ESM, with
types.

| Runtime | |
|---|---|
| Node.js 22.18+ | the target: every suite runs on it in CI (zstd batches need its zlib's zstd, Node 22.15+) |
| Bun | every suite, acceptance included, runs on it in CI too |
| Deno | not tested (its `node:` compatibility may well do) |

```sh
npm install @aperiodic-io/leader0-client   # (on npm from a later release; until then, build it here)
```

## Quickstart

```ts
import { Client, Start } from "@aperiodic-io/leader0-client";

const client = Client.connect(["tcp://10.0.0.1:7000", "tcp://10.0.0.2:7000", "tcp://10.0.0.3:7000"], token);

// a producer: a writer log of the stream at a new epoch; a dedup id an event
const p = client.producer("raw.trades.x", "feed-a");
p.send(timeUs, "trade-1", payload); // (event time in µs, dedup id, payload)
await p.flush(); // sent; up to 128 batches wait for their acks at once
await p.sync(); // every one acknowledged: durable on 2 nodes

// a reader group, from its committed position
const r = await client.consumer("raw.trades.x", "archiver", Start.committed(Start.beginning()));
for (let ev = await r.poll(); ev.length; ev = await r.poll()) for (const e of ev) handle(e);
await r.commit(); // resume here next time, on any node

// a live feed from there: on any error but a timeout, open another from t.cursor
const t = await client.tail("raw.trades.x", r.cursor);
const events = await t.next(1000); // TimeoutError if none within a second

client.close();
```

Numbers that are u64 on the wire (epochs, sequences, times, floors) are `bigint`s; where an
argument takes one, a safe-integer `number` is taken too. Payloads, keys and dedup ids are
`Uint8Array`s, or strings (their UTF-8). A `tls://` node's certificate is checked against
`ca` (PEM; none: the system's CAs) for the address's host, or `serverName`:

```ts
const client = Client.connect(["tls://10.0.0.1:7000"], token, { ca: readFileSync("ca.pem") });
```

## What it does

| | |
|---|---|
| Appends | `client.append` (a batch of an identity you choose: stream, writer, epoch, first sequence), `client.appendMany` (several, one AppendMany frame a node, an ack each), `client.producer` (numbers its log; `flush` sends without waiting, up to 128 batches (8 MiB) out at once, and `sync` waits for each, oldest first; a batch unknown at its deadline is kept, the oldest still, and sent again, its very bytes). Batches are PCB3, PCZ4 (LZ4) or PCZ5 (zstd, a producer's default where the runtime has it) |
| Reads | `client.consumer` (from the beginning, the end, a time, a group's position; caught up only when enough of the stream's nodes say so), `client.consumerAt` (from a cursor you kept), `client.position`, `client.rewind`, `client.tail` (a live feed of one stream from a cursor), `client.follow` (a live feed of a set of streams, a part on each stream's preferred node, changed while it runs) |
| Streams | `client.latest` (a compacted stream's newest value of each key, merged from enough nodes), `client.streams`, `client.delete`, `client.deletedBelow` |
| Owned streams | `client.own`, `client.takeover`, and the `Owner`'s `append`, `checkpoint`, `handoff`, `read`, `told`, `readCheckpoint`, `lastHandoff` (a takeover fences the owner before; `own`, refused Fenced(f), claims again once at max(clock, f + 1), whoever the fence is of; a second refusal is the answer) |
| Codecs | `encodeBatch`, `decodeBatch` (every batch format a node has written: PCB1..3, PCZ2..5), `dedupKey`, `xxh3_64`, `xxh3_128` |

## How it behaves

- **Routing.** A stream's requests go first to its preferred node, `xxh3(stream) % nodes`, as
  every SDK picks it. Its nodes are discovered from a node (`nodes`): a producer's writer log goes
  to one of them, and a read asks them, the one read last first. A failed append goes to the
  next node, the same bytes (a retry the node takes as a duplicate), with backoff after each
  round, until `appendDeadlineMs` (30 s).
- **Connections.** One multiplexed connection a node, opened on first use, many requests in
  flight on it, each to its `rpcTimeoutMs` (1.5 s); any failure drops it, and the next request
  dials again. A tail and a follow have connections of their own: close each. A connection holds
  the process open only while something waits on it.
- **Errors.** Every error is a `Leader0Error`, its `code` the C client's status, its class one of
  the taxonomy every client shares ([`clients/ARCHITECTURE.md`](../ARCHITECTURE.md)):

  | TypeScript | Go | Rust | C |
  |---|---|---|---|
  | `RefusedError` | `ErrRefused` | `Error::append_refused()` | `L0_REFUSED` |
  | `OutcomeUnknownError` | `ErrOutcomeUnknown` | `Error::outcome_unknown()` | `L0_OUTCOME_UNKNOWN` |
  | `StillInFlightError` (a producer's oldest batch, kept and sent again) | `ErrStillInFlight` | | `L0_OUTCOME_UNKNOWN`, or `L0_IO` if never sent |
  | `NotSentError` (no node could be dialled: nothing was sent) | `notSent` | `NotSent` | `L0_IO` |
  | `OldProtocolError` | `ErrOldProtocol` | the hello's protocol error | `L0_OLD_PROTOCOL` |
  | `ClosedError` | `ErrClosed` | | `L0_CLOSED` |
  | `RefusedError.reason`: `conflict`, `rejected` (an append's ack), `fenced`, `deleted` (an owner, with `epoch`), `malformed` | `*Refused` for an owner's | `Error::refused()` for an owner's | `L0_REFUSED` + `l0_owner_refusal` |
  | `ReclaimError` (the owner's node holds its claim no more: claim again) | `*OwnerAnswer{reclaim}` | `Error::reclaim()` | `L0_REMOTE` + `"reclaim"` |
  | `OwnerAnswerError` (`seq_mismatch`, with `at`) | `*OwnerAnswer` | `OwnerAnswer` | `L0_REMOTE` + `l0_owner_refusal` |
  | `TimeoutError`, `TransportError`, `ProtocolError`, `RemoteError`, `InvalidArgumentError`, `UnsupportedError` | | | `L0_TIMEOUT`, `L0_IO`, `L0_PROTOCOL`, `L0_REMOTE`, `L0_INVALID`, `L0_UNSUPPORTED` |

  A refusal after an attempt whose outcome was unknown is `OutcomeUnknownError` (its `refused`
  the refusal's reason): that attempt may have stored the batch. A refused batch refuses every batch after it in its producer's
  epoch (they lie past its gap, never read), and the producer goes on in a new epoch from
  sequence 0 (`p.epoch`, `p.nextSeq`): `max(clock, old + 1)`. A node fences a writer below the
  newest epoch it holds of it (a `rejected` ack): refused so, the producer asks the stream's
  nodes (`Control::Ends`) for that newest epoch and goes past it, `max(clock, old + 1, newest + 1)`,
  so a producer of the writer whose clock ran ahead does not shut it out for as long as the clock
  is ahead (R18), also when the refusal came after an attempt of an outcome unknown; with no node
  answering, the clock's. A node that has promised the
  stream to an owner refuses plain writers (a bare `rejected` ack, including after a claim that
  later failed) until the stream is deleted.
- **Deletes** go to one node at most, the first from the stream's that takes the dial (a delete
  applied again would delete a writer that started in between). Unanswered, the floor asked of
  another node says whether it took effect; else `OutcomeUnknownError`, and `deletedBelow`
  tells later.
- **Owners.** An owner's append its node took and did not answer (or answered unknown) is
  `OutcomeUnknownError`, and the owner takes no other append until taken over again (and read).
- **Concurrency.** A producer's calls are queued in their order; a consumer, a tail, a follow
  and an owner are one caller's each. A client serves any number at once.

**Not here (yet)**, which the Go and Rust SDKs have (as the C client has not): a producer's
coalescing of flushes into one batch while acks are out, a client's window of appends waiting
for one AppendMany frame, a reader's dedup window of ids it delivered, the fold of a cursor of
more than 1024 writer logs (past 4096 a poll is refused), per-flush outcomes (`Reap`), and the
control events' parser. A position's merge is the C client's (the higher generation's, else per
log the furthest), not the Go SDK's by order.

## Tests

```sh
npm ci
npm test                                   # every suite (the acceptance ones skip without a node)
LEADER0_NODE=../../target/release/leader0-node npm run coverage   # with the coverage floors
./ci.sh                                    # what CI runs: types, build, coverage, fuzz, Bun, the package
LEADER0_CLIENTS=$PWD/.. FC_RUNS=30 npx stryker run   # mutation testing of src (reports/mutation)
```

The floors (`npm run coverage`, over every suite): 90% of the lines and functions and 85% of the
branches of `src/`.

- `fixtures.test.ts`: the shared golden corpus (`clients/fixtures`) and `clients/conformance/damaged.json`
  (every entry refused): every batch format reads as its entry says, today's encoder writes Rust's, Go's and C's bytes, frames and control requests
  byte for byte, answers, timed batches cut anywhere refused, every bit of a batch flipped
  refused, the six odd zstd blocks refused, xxh3 and dedup keys.
- `props.test.ts` (fast-check; `FC_SEED` replays, `FC_RUNS` sets the runs): batches of every codec
  round-trip and refuse any flipped bit, cut or added byte; a read's batches against a reference
  of what a cursor takes; JSON with exact u64s; LZ4 and zstd blocks; the merge of nodes' newest
  values against a reference; cursors; xxh3 at a length of each of its branches; a producer's
  epoch after a refusal, and every epoch the process takes above the one before.
- `model.test.ts`: an append's settling against the Pipeline model's `unsure`, and three state
  machines (`fc.commands`), each checked against a reference after every step, over fake nodes
  with injected faults: the mesh's retry and failover (nodes acking, refusing, silent, closing,
  down), the producer's window (each batch a fate; a refusal starting a new epoch, past the
  writer's newest a fencing node names; a stall leaving one in flight, none sent ahead of it), and the reader's cursor (the node read first behind, nodes silent or answering
  garbage). Each was checked to catch a bug put in on purpose.
- `fuzz.test.ts`: every decoder of a node's bytes over mutations of the corpus (`FUZZ_ITERS`,
  `FUZZ_SEED`): it reads, or refuses with a `ProtocolError`, never anything else.
- `client.test.ts`: the client against fake nodes in the process: every ack status, an error
  frame, silence, a closed connection, an old protocol, a refused token; AppendMany's acks; the
  producer's window; quorum reads; tails and follows; deletes; owners.
- `acceptance.test.ts`: real `leader0-node` processes (`$LEADER0_NODE`), a test of each scenario of
  `clients/conformance/scenarios.json` and one that none is missing: append and read back
  with a group's position resumed through another client, large events, a token refused,
  replicas' duplicates dropped and a retry deduplicated, an owned stream taken over and the old
  owner fenced, a node killed mid-append, a producer's window across its node's kill, outcome
  unknown on a stalled node (a producer's batch, a delete, an owner's append), a delete whose
  node is down, a tail and a follow across a node's kill, a producer behind one whose clock ran
  ahead, and a cluster over TLS.

## Publishing

`package.json` is ready for `npm publish` (`prepack` builds `dist/`). The release workflow publishes
it only with the repository variable `NPM_PUBLISH` set (docs/RELEASING.md): 0.9.0 is not on npm.
