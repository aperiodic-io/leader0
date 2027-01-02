# Leader0 TypeScript client (native protocol)

A TypeScript client for Leader0's native protocol: the same binary wire, batches and retry rules
as the [Rust](../rust/README.md) and [Go](../go/README.md) clients, spoken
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
| Appends | `client.append` (a batch of an identity you choose: stream, writer, epoch, first sequence), `client.appendMany` (several, one AppendMany frame a node, an ack each), `client.producer` (numbers its log; `flush` sends without waiting, up to 128 batches (8 MiB) out at once, and `sync` waits for each, oldest first; a batch unknown at its deadline is kept, the oldest still, and sent again, its very bytes). Batches are PCB4, PCZ6 (LZ4) or PCZ7 (zstd, a producer's default where the runtime has it) |
| Reads | `client.consumer` (from the beginning, the end, a time, a group's position; caught up only when enough of the stream's nodes say so), `client.consumerAt` (from a cursor you kept), `client.position`, `client.rewind`, `client.tail` (a live feed of one stream from a cursor), `client.follow` (a live feed of a set of streams on one connection, changed while it runs) |
| Streams | `client.latest` (a compacted stream's newest value of each key, merged from enough nodes), `client.streams`, `client.delete`, `client.deletedBelow` |
| Owned streams | `client.own`, `client.takeover`, and the `Owner`'s `append`, `checkpoint`, `handoff`, `read`, `told`, `readCheckpoint`, `lastHandoff` (a takeover fences the owner before; `own`, refused Fenced(f), claims again once at max(clock, f + 1), whoever the fence is of; a second refusal is the answer) |
| Codecs | `encodeBatch`, `decodeBatch` (PCB4, PCZ6, PCZ7), `dedupKey`, `xxh3_64`, `xxh3_128` |

## How it behaves

- **Routing.** Any node of a cell takes any request. Every request (a control request, a read, a
  tail or a follow, a commit, a delete, an owner's claim, an append) goes first to the node that
  answered the client last, of any stream, and to the next of the nodes it was given only in place
  of one that failed. A producer asks where its stream is once, at its first append (`nodes`): as
  many copies as the nodes listed, two at most, sent to the node that answered. A read is caught
  up only when enough of the stream's nodes say so (two of three), and so are `latest` and a start
  at the end or a time; a group's position is one node's answer (the cell's is read after a
  barrier with its leader). A failed append goes to the next node, the same bytes (a retry the
  node takes as a duplicate), with backoff after each round, until `appendDeadlineMs` (30 s).
- **Following a leader.** Where the nodes say which leader they follow (R21), a producer starts at
  the node that a node lists first. Its unanswered batches move, in their order and with the same
  bytes, to the leader another node names once their own has been silent for about 75 ms, follows
  nobody or is behind; and to the next node at once when the connection closes. This runs in the
  event loop, also between `flush` and `sync`: a loop that is kept busy moves nothing.
- **Connections.** One multiplexed connection a node, opened on first use, many requests in flight
  on it, each to its `rpcTimeoutMs` (1.5 s); any failure drops it, and the next request dials
  again. Where the nodes name a leader, a request that times out leaves one that its node is still
  heard on as it is, and has another closed once no other request waits on it. A tail and a follow
  have connections of their own: close each. A connection holds the process open only while
  something waits on it.
- **Errors.** Every error is a `Leader0Error`, its `code` a status name (`L0_REFUSED`, ...), its
  class one of the taxonomy every client shares ([`clients/ARCHITECTURE.md`](../ARCHITECTURE.md)):

  | TypeScript | Go | Rust | `code` |
  |---|---|---|---|
  | `RefusedError` | `ErrRefused` | `Error::append_refused()` | `L0_REFUSED` |
  | `OutcomeUnknownError` | `ErrOutcomeUnknown` | `Error::outcome_unknown()` | `L0_OUTCOME_UNKNOWN` |
  | `StillInFlightError` (a producer's oldest batch, kept and sent again) | `ErrStillInFlight` | | `L0_OUTCOME_UNKNOWN`, or `L0_IO` if never sent |
  | `NotSentError` (no node could be dialled: nothing was sent) | `NotSent` | `Error::not_sent()` | `L0_IO` |
  | `OldProtocolError` | `ErrOldProtocol` | the hello's protocol error | `L0_OLD_PROTOCOL` |
  | `ClosedError` | `ErrClosed` | | `L0_CLOSED` |
  | `RefusedError.reason`: `conflict`, `rejected` (an append's ack), `fenced`, `deleted` (an owner, with `epoch`), `malformed` | `*Refused` for an owner's | `Error::refused()` for an owner's | `L0_REFUSED` |
  | `ReclaimError` (the owner's node holds its claim no more: claim again) | `*OwnerAnswer{reclaim}` | `Error::reclaim()` | `L0_REMOTE` |
  | `OwnerAnswerError` (`seq_mismatch`, with `at`) | `*OwnerAnswer` | `OwnerAnswer` | `L0_REMOTE` |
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
- **Deletes** go to one node at most, the first that takes the dial from the one that answered
  the client last (a delete
  applied again would delete a writer that started in between). Unanswered, the floor asked of
  another node says whether it took effect; else `OutcomeUnknownError`, and `deletedBelow`
  tells later.
- **Owners.** An owner's append its node took and did not answer (or answered unknown) is
  `OutcomeUnknownError`, and the owner takes no other append until taken over again (and read).
- **Concurrency.** A producer's calls are queued in their order; a consumer, a tail, a follow
  and an owner are one caller's each. A client serves any number at once.

**Not here (yet)**, which the Go and Rust SDKs have: a producer's coalescing of flushes into one
batch while acks are out, a client's window of appends waiting for one AppendMany frame, a
reader's dedup window of ids it delivered, the fold of a cursor of more than 1024 writer logs
(past 4096 a poll is refused), per-flush outcomes (`Reap`), and the control events' parser.

## The gateway's HTTP API and the agent helpers

`@aperiodic-io/leader0-client/gateway` is a client of a Leader0 gateway's HTTP API: append,
read, tail, own a stream, fork it, delete, list, usage, a journal of an agent's tool calls,
mailboxes and cassettes. It uses only the platform (`fetch`, a `ReadableStream`), and
`resumable-stream` is built on it. The gateway is `leader0-gateway-community`
(`crates/gateway-community`).

An encoder (`writer`, `claim(stream, { encode: true })`) reads `codec.wasm` beside
`gateway/codec.js`, which the package carries. In a checkout, build it with `../codec/build.sh` (Rust and clang):
everything else works without it.

Tests are in `tests/gateway`, against a fake gateway. The live ones run only when
`LEADER0_BIN_DIR` names a directory holding `leader0-node` and `leader0-gateway-community`,
and those that encode only when `codec.wasm` is there (`ci.sh` builds it); both are skipped otherwise.

### Agent mailboxes: request and reply by correlation id

The TypeScript and Python SDKs keep the same agent conventions, byte for byte, so an agent in
either answers a requester in the other. An agent's mailbox is the
stream `inbox(prefix, id)`; a message is `{ id, replyTo, body }`, sent with its id as its dedup
id (`send`). The agents' streams are those under `<prefix>/agents/` (a session's under
`agents/sessions/`), which the door keeps raw: a requester's reply
stream is one too. Don't put encoded data (a session's log, a recording) under `agents/`.

```js
import { Leader0, inbox, reply } from '@aperiodic-io/leader0-client/gateway';
const leader0 = new Leader0({ url: process.env.LEADER0_URL, key: process.env.LEADER0_KEY });

// the requester: one reply stream of its own, a request at a time
const asker = leader0.requester('acme/agents/c1/replies');
const id = await asker.request(inbox('acme', 'a1'), '{"q":"2+2"}');
const saved = asker.cursor; // keep it to wait again after a restart
const answer = await asker.reply(id, { timeoutMs: 30_000 }); // null if none came

// the agent: from where its group committed, its replies sent before it commits
const mailbox = leader0.mailbox('acme', 'a1');
for (const m of await mailbox.next()) await leader0.send(m.replyTo, reply(m, 'four'));
await mailbox.commit();
```

- **A reply is taken by its id**, passing over every other: a late reply to a request given up,
  or a duplicate from an agent that died after its reply and before its commit.
- **No timeout on the service's side**: `reply` bounds its own wait, and gives `null`.
- **A restart mid-wait** waits again from the cursor saved with the request:
  `leader0.requester(replyTo, { cursor: saved }).reply(id)`.
- **An event that is not a message** is passed over, with a warning: it never stops a reader.
- **A mailbox** reads from its group's committed position, so what is sent while the agent is
  down waits for it, and a request it read and did not commit comes again.
- **A message sent again** is stored once only where the nodes keep dedup ids
  (`dedup_window_ms`, off by default): a reader passes duplicates over by id.

Python has the same: `inbox`, `Message(id, reply_to, body)` with `encode`, `decode` and
`reply`, and `Leader0.send`, `requester` and `mailbox` (`leader0_client.gateway`).

### `@aperiodic-io/leader0-client/claude-agent-sdk`: a Claude Agent SDK session store

`new Leader0SessionStore(leader0)` as the
[Claude Agent SDK](https://code.claude.com/docs/en/agent-sdk/session-storage)'s `sessionStore`: a
session begun on one machine is resumed on another, by the Python SDK too
([its page](../../docs/CLAUDE-AGENT-SDK.md)). It needs Node's or Bun's `node:crypto`, and no
`@anthropic-ai/claude-agent-sdk` import.

### `@aperiodic-io/leader0-client/langgraph`: a LangGraph checkpointer

`new Leader0Saver(leader0, { exclusive: true })`, with `durability: 'sync'` in the run's config, as a
[LangGraph](https://docs.langchain.com/oss/javascript/langgraph/persistence) graph's `checkpointer`: a
thread is resumed by any process, and one run goes on with it at a time
([its page](../../docs/LANGGRAPH.md)). Install `@langchain/langgraph-checkpoint`, 1.2.3 or newer,
and `@langchain/core` beside `@langchain/langgraph`.

### `@aperiodic-io/leader0-client/resumable-stream`: Vercel's resumable streams, without Redis

The same API as Vercel's [`resumable-stream`](https://www.npmjs.com/package/resumable-stream):
`createResumableStreamContext`, `resumableStream`, `createNewResumableStream`,
`resumeExistingStream` and `hasExistingStream`. Change the import and say where the streams go:

```ts
import { createResumableStreamContext } from '@aperiodic-io/leader0-client/resumable-stream';
import { after } from 'next/server';

// LEADER0_URL and LEADER0_KEY in the environment (or `leader0: new Leader0({ url, key })`)
const streams = createResumableStreamContext({ keyPrefix: 'acme/chat', waitUntil: after });
```

A stream id is the Leader0 stream `{keyPrefix}/{id}`, so `keyPrefix` is under your key's
prefix. **A stream id names one answer** (one generation), as Vercel's do: give each
generation a new id (the AI SDK's `generateId()`) and keep it on the chat while it runs
(`activeStreamId`). `createNewResumableStream` refuses an id that holds a stream
(`StreamIdInUse`), and leaves that stream to its producer.

The producer claims the stream (`Leader0.claim`) and appends each chunk as an event,
`{"chunk": "..."}`, then `{"done": true}` at the end. A resume follows that stream from its
start, less `skipCharacters` (characters as a JavaScript string counts them; a start ignores
it, as Vercel's does).

What it adds over the original, which holds the stream in the producer's memory and Redis:

- **The producer's process can die.** Every chunk acknowledged is on the nodes' disks, and a
  reader on another machine resumes it whole. A reader that hears nothing new for `idleMs`
  (30 s; an option of the context) ends there, so a dead producer leaves no reader waiting.
  Nothing finishes the answer: start it again under a new id.
- **Any number of readers, on any device**, follow one stream: each gets the whole text once.
- **Abort works**: `streams.stop(id)` from any process claims the stream, which fences its
  producer, and appends `{"stop": true}`, which ends every reader. The producer sees the stop
  event at once and cancels its source (the model call), even while the model sends nothing.
  `hasExistingStream` then answers `"DONE"`.
- **A failure stops the stream**: a model call that fails, or a producer whose gateway
  restarted (it can append nothing more), appends the stop event by a claim of its own.

`hasExistingStream(id)` answers `null` (no stream), `"DONE"` (it ended or was stopped) or
`true`. `resumeExistingStream` gives `undefined` for no stream and `null` for one that ended.

The AI SDK's routes: the POST that generates starts a stream under a new id and keeps it on
the chat; the resume route,
[`examples/next/app/api/chat/[id]/stream/route.ts`](examples/next/app/api/chat/%5Bid%5D/stream/route.ts),
loads the chat **for the session's user** (anyone who knows a stream id can read its answer:
check who asks before you resume one) and resumes its `activeStreamId`:

```ts
// POST /api/chat: in streamText(...).toUIMessageStreamResponse({ consumeSseStream })
consumeSseStream: async ({ stream }) => {
  const streamId = generateId();
  await saveChat({ id: chatId, activeStreamId: streamId }); // cleared in onFinish
  await streams.createNewResumableStream(streamId, () => stream);
},
```

A stream id with a `.` or `..` path segment is refused with a `TypeError` (it would name
another stream); ids from `generateId()` have none.

Limits, each with its way up:

- One append a chunk, each acknowledged on disk: a model that streams faster than appends
  are acknowledged waits for them. Coalescing the chunks that arrive during an append is the
  upgrade.
- `hasExistingStream` reads the stream to its last event (an answer: kilobytes).
- Two calls that start one id at the very same time: a claim fences, so the later one either
  follows the earlier's answer or ends it there (each reader gets one answer, or the start of
  one, never two). Start a stream from one place (the POST).
- A producer keeps a second tail of its own stream open, for the stop event.

### AG-UI threads

A Leader0 gateway keeps an agent's [AG-UI](https://docs.ag-ui.com) events in a thread
(`POST /v1/agui/threads/{thread}/events`) and replays them to any device as AG-UI's
server-sent events, from the start or an offset, live, resuming by `Last-Event-ID`. A device
steers the running agent by posting input (user messages, `resume` for interrupts) to
`/v1/agui/threads/{thread}/input`, which the agent follows the same way.
[`examples/agui/thread.ts`](examples/agui/thread.ts) is the device's side as an
`@ag-ui/client` agent: `connectAgent()` replays and follows the thread (its `messages` and
`state` rebuilt as AG-UI's own agents do), and `runAgent()` posts the new user messages and
`resume` as input.

### Cassettes: record once, replay in CI

`leader0.cassette({ record })`, `cassette({ replay })` and `cassette({ replay, until, record })`
give the base URL and headers for a model client pointed at the gateway's proxy
(`new Anthropic({ baseURL, defaultHeaders: headers })`).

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
  (every entry refused): every batch format reads as its entry says, today's encoder writes Rust's and Go's bytes, frames and control requests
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
