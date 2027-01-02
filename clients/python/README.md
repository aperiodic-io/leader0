# leader0-client: the Python client

A pure-Python client for [Leader0](https://github.com/aperiodic-io/leader0)'s native protocol. It
speaks the nodes' binary wire over TCP or TLS, with the same batches, retry rules and errors as
the Rust and Go SDKs, written natively: no C extension, no HTTP door, no Rust toolchain. It
is asyncio first, with a blocking client of the same shape (`leader0_client.sync`). It needs
Python 3.10 or later and is typed (`mypy --strict` clean).

```sh
pip install "leader0-client[zstd]"   # (the extra: zstd batches before Python 3.14)
```

zstd batches (PCZ7) are every Go and Rust producer's default. The client reads and writes
them with the standard library's `compression.zstd` from Python 3.14, and with
[`zstandard`](https://pypi.org/project/zstandard/) (the `zstd` extra) before it. Without either,
a zstd batch read raises `Unsupported`, and a producer writes uncompressed batches (PCB4).
`leader0_client.codec.HAS_ZSTD` says which one you have. LZ4 batches (PCZ6) are read in
pure Python.

The package is `leader0-client`, imported as `leader0_client`: the name every Leader0 SDK has
(crates.io, npm, PyPI).

## Quickstart

```python
import asyncio
from leader0_client import Client, Start

async def main() -> None:
    nodes = ["tcp://10.0.0.1:7000", "tcp://10.0.0.2:7000", "tcp://10.0.0.3:7000"]
    async with Client(nodes, "my-token") as c:
        # Write: one writer log of the stream at a new epoch. A dedup id per event.
        p = c.producer("orders", "checkout-service")
        p.send(time_us, b"order-1001", payload)
        await p.flush()   # sent; up to 128 batches wait for their acks at once
        await p.sync()    # every one acknowledged: durable on two nodes

        # Read, resuming from the group's last commit
        r = await c.consumer("orders", "billing", Start.COMMITTED_OR_BEGINNING)
        while events := await r.poll(1 << 20):
            for e in events:
                handle(e.payload)
        await r.commit()

        # A live feed from there: on any error, open another from t.cursor
        async with await c.tail("orders", r.cursor) as t:
            async for events in t:
                ...

asyncio.run(main())
```

The same calls block with `leader0_client.sync.Client`:

```python
from leader0_client import sync

with sync.Client(nodes, "my-token") as c:
    p = c.producer("orders", "checkout-service")
    p.send(time_us, b"order-1001", payload)
    p.flush()
    p.sync()
```

| | |
|---|---|
| Appends | `append` (a batch of an identity you choose: stream, writer, epoch, first sequence), `append_many` (several, in one AppendMany frame per node, with an outcome for each), `producer` (numbers its log: `send`, `put`, `flush` without waiting, `sync`) |
| Reads | `consumer` (from the beginning, the end, a time, or a group's position; caught up only when enough of the stream's nodes say so), `consumer_at`, `position`, `rewind`, `tail` (a live feed of one stream from a cursor), `follow` (a live feed of a set of streams on one node, changed while it runs) |
| Streams | `latest` (a compacted stream's newest value of each key, merged from enough nodes), `streams`, `delete`, `deleted_below` |
| Owned streams | `own`, `takeover`, `Owner.append` / `checkpoint` / `handoff` / `read` / `told` / `read_checkpoint` / `last_handoff` |
| Codec | `leader0_client.codec`: batches, frames, cursors, control requests, xxh3, dedup keys |

## Layers

The package follows [clients/ARCHITECTURE.md](../ARCHITECTURE.md), the one architecture every
client of the native protocol shares (Rust, Go, TypeScript, Python). Each layer is a
module, and the rules (R1 to R17) and errors are named the same as in the other clients:

| Module | Layer |
|---|---|
| `codec` (and `_xxh3`) | frames, batches, control JSON, owner frames, cursors, xxh3, dedup keys (R14, R16) |
| `connection` | one socket to one node, requests matched to answers by id, a feed's frames queued |
| `mesh` | routing (R17: the node that answered last first), a stream's nodes, the dial and its hello (R10), failover with backoff and the same bytes (R1 to R5), quorums (R11), an owner's request to the next node (R8) |
| `follow` | a producer's home, and its moves to the leader a node names (R21) |
| `producer` | a writer log's numbering and window, outcomes oldest first (R9) |
| `reader` | consumers, cursors (R11, R12), tails (R13), follows |
| `owner` | owned streams (R7, R8) |
| `client` | `Client`: the mesh with every layer's calls on it; `sync`: the same, blocking |
| `errors` | the taxonomy below |

## How it behaves

- **Routing.** Any node of a cell takes any request: every request (a control, a read, a tail or
  a feed, a delete, a claim, a commit, an append) goes first to the node that answered the client
  last, of every stream alike, and to the next of the nodes given only when that one fails; the
  node that answered is the next request's first. A failed append goes to the next node with the
  same bytes (the node takes the retry as a duplicate), with backoff after each round, until
  `append_deadline` (30 s). A read that must hear from several nodes (a poll's "nothing more",
  `latest`, a start at the end or a time) asks the stream's nodes as a node lists them (`nodes`),
  those the client was not given learnt at the addresses they are named by, starting with the
  one read last. A group's position (`position`, a consumer from its commit) is one node's answer:
  a node of a cell answers it after a barrier with the leader, so it holds every commit
  acknowledged before. A producer asks where its stream is once, at its first append, and sends
  to its home, failing over the same way.
- **Following a leader.** Where the nodes say which leader they follow (R21), a producer starts at
  the node that a node lists first. Its unanswered batches move, in their order and with the same
  bytes, to the leader another node names once their own has been silent for about 75 ms, follows
  nobody or is behind; and to the next node at once when the connection closes. This runs in the
  client's event loop, also between `flush` and `sync`: a loop that is kept busy moves nothing.
- **Connections.** There is one connection per node, opened on first use. Its requests are
  multiplexed by request id. It is dropped on any failure, so a hung connection is not reused.
  A producer, a tail and a feed each have connections of their own (close them with their own
  `close`). Where the nodes name a leader, producers share the client's, and one that a node is
  still heard on is kept when a request on it fails; a silent one closes once nothing waits on it.
  `rpc_timeout` (1.5 s) bounds a request and a dial.
- **Errors.** Every error is a `Leader0Error` and follows the other SDKs' classification:

  | Python | Go | Means |
  |---|---|---|
  | `Refused` (`reason`: `conflict`, `rejected`) | `ErrRefused` | none of the batch is stored |
  | `OwnerRefused` (a `Refused`; `reason`: `fenced`, `deleted`, `malformed`; `epoch`) | `*Refused` | nothing stored |
  | `Reclaim` (an `OwnerAnswer`) | `*OwnerAnswer` "reclaim" | the owner's node holds the claim no more: own again |
  | `OutcomeUnknown` | `ErrOutcomeUnknown` | it may be stored; not sent again |
  | `StillInFlight` (`sent`) | `ErrStillInFlight` | the oldest batch is unsettled at its deadline; kept and sent again by the next `flush` / `sync` |
  | `NotSent` | `NotSent` | no node could be dialled: the request did nothing |
  | `OldProtocol` | `ErrOldProtocol` | the node is older than this client takes |
  | `Closed` | `ErrClosed` | the client or feed is closed |

  `TransportError` (sent, and the connection failed before its answer: it may have been
  applied; `NotSent` and `Timeout` are kinds of it), `ProtocolError` (bytes that do not read),
  `RemoteError` and `OwnerAnswer` (`seq_mismatch`), `InvalidArgument` and `Unsupported` complete
  it, as clients/ARCHITECTURE.md names them.
- **NotSent and OutcomeUnknown.** A request that reached no node (every dial failed, or a
  refused token: the node closes the connection at the hello) did nothing, and the call raises
  `NotSent`. A request a node took and did not answer may have been applied, and an append
  raises `OutcomeUnknown` once its deadline passes. A refusal that follows an attempt whose
  outcome was unknown is also `OutcomeUnknown`, its `refused` naming the refusal's reason.
- **Delete.** A delete is sent to one node at most: the first, starting at the node that
  answered the client last, that takes the dial. Applied twice, a delete would also delete a writer that
  started in between. If the node does not answer, another node is asked for the stream's floor.
  If the floor has risen, the delete took effect. Otherwise the call raises `OutcomeUnknown`, and
  `deleted_below` tells you later. If no node could be dialled, it raises `NotSent`.
- **Owners.** An owner's append that its node took and did not answer (or answered "unknown")
  is `OutcomeUnknown`, and so is every later append of that owner: take the stream over again,
  and read. A refused append stored nothing. An append that reached no node
  stored nothing either (`NotSent`), and the owner can go on. `own` claims at the clock; a claim no
  node answered is claimed again, newer than the lost one. Refused `fenced` at `f`, it claims
  again once, at `max(clock, f + 1)`, whoever the fence is of: the later claim takes the stream
  over, as any takeover does. A second refusal is the answer. An answer that names a fence below
  the epoch claimed (a node does not say it) is not claimed past.
- **Producers.** Up to 128 batches (8 MiB) are in flight, and their outcomes are told oldest
  first. When a batch is refused, every later batch in its epoch is refused with it (they lie
  past its gap), and the producer goes on in a new epoch, numbering from 0; the events you sent
  and did not flush yet go there. The new epoch is the clock's, above the old one. A batch
  refused `rejected` was below the newest epoch a node holds for its writer, perhaps one
  another producer of the writer took with a clock ahead of this one's: the producer asks the
  stream's nodes (`Control::Ends`) for that epoch and goes past it, so it is refused once, not
  for as long as the other clock is ahead (R18). It does so too for a `rejected` after an
  attempt of unknown outcome (`OutcomeUnknown`, `refused == "rejected"`). A node that has promised the stream to an owner
  refuses plain writers (a bare `rejected` ack, including after a claim that later failed) until
  the stream is deleted. Epochs are taken under a lock: producers opened at once on several
  threads never share one.
- **Threads.** A `Client` lives in one event loop. A `sync.Client` runs its own loop, so it
  belongs to one thread: give each thread its own client.
- **TLS.** A `tls://host:port` node's certificate is checked against the system's CAs, or
  `ca_file` / `ssl_context`, for the address's host or `server_name`. As with the Go SDK,
  a CA without a key-usage extension is accepted (Python 3.13's strict X.509 flag is cleared).
  Clients are known by their token, not by a certificate.

### Not here, compared with the Go SDK

Not ported: a producer coalescing flushes into one batch while acks
are out, a consumer's dedup window of the ids it delivered, folding a cursor of more than 1024
writer logs (past 4096, a poll is refused), lz4 for writing (lz4 batches are read), and Go's
`AppendWindow` of AppendMany frames per node.

## The gateway's HTTP API and the agent helpers

The package also holds a blocking client of a Leader0 gateway's HTTP API, and helpers for
agents on it. The gateway is `leader0-gateway-community`
(`crates/gateway-community`).

```python
from leader0_client.gateway import Leader0

with Leader0("https://leader0.example", key) as leader0:
    leader0.append("acme/session-1", '{"role": "user", "content": "hello"}')
    for page in leader0.tail("acme/session-1"):
        for event in page.events:
            print(event.body)
```

- `leader0_client.gateway`: append, read, tail, delete, list and usage; owned streams (`claim`,
  checkpoints, handoffs, `fork`); a journal of an agent's tool calls (`journal`); agents'
  mailboxes and request and reply by correlation id (`mailbox`, `requester`, `send`); and
  `cassette`, to record a model client's calls through the gateway's proxy and replay them.
- `leader0_client.openai_agents.Leader0Session`: an [OpenAI Agents
  SDK](https://openai.github.io/openai-agents-python/) session kept in an owned stream. It
  needs no `openai-agents` import.
- `leader0_client.claude_agent_sdk.Leader0SessionStore`: a [Claude Agent
  SDK](https://code.claude.com/docs/en/agent-sdk/session-storage) session store
  ([its page](../../docs/CLAUDE-AGENT-SDK.md)). It needs `anyio` 4.1 or newer, which `claude-agent-sdk` installs.
- `leader0_client.langgraph.Leader0Saver`: a
  [LangGraph](https://docs.langchain.com/oss/python/langgraph/persistence) checkpointer
  ([its page](../../docs/LANGGRAPH.md)), of Python 3.11 and newer: `leader0-client[langgraph]`.
- `leader0_client.extents`: the encoder behind `writer` and `claim(..., encode=True)`. It loads
  the trace codec's shared library (`LEADER0_CODEC`, or beside the module). The wheel for
  Linux x86_64 with glibc 2.34 or newer carries it. Elsewhere pip installs the pure wheel, without it: build it
  with `clients/codec/build.sh` (Rust and clang); everything else works without it.

## Tests

```sh
cd clients/python
pip install -e ".[dev]"
pytest                                     # unit, property, fuzz, fake nodes; acceptance skipped
LEADER0_NODE=../../target/release/leader0-node pytest   # and the acceptance scenarios
LEADER0_NODE=../../target/release/leader0-node ./ci.sh  # what CI runs: lint, mypy, tests, coverage floor, wheel
```

CI installs the dev dependencies from `ci-requirements-<version>.txt`, pinned per Python version so
a dependency release cannot break every PR. To bump one, run
`./ci-requirements.sh --upgrade-package <name>` (or `--upgrade` for all of them) and commit the
regenerated files.

- `test_conformance.py`: [clients/conformance](../conformance): every entry of `damaged.json`
  refused with `ProtocolError` and nothing else (R14), and the acceptance suite naming every
  scenario of `scenarios.json` by id.
- `test_wire.py`: the shared golden corpus (`clients/fixtures`). Every batch format reads as its
  entry says, and today's encoder writes Rust's and Go's bytes. Frames, AppendMany frames and
  acks, and control requests match byte for byte. Answers read, a timed read cut anywhere is
  refused, every flipped bit of a batch is refused, and the odd zstd blocks are refused. It
  also checks xxh3, dedup keys and fork events.
- `test_props.py` (hypothesis): batches round-trip in either codec and refuse any flipped bit
  or cut. A read's events are checked against a reference of what a cursor takes, LZ4 blocks
  against a reference encoder, the latest merge against a reference model, and xxh3-64/128
  against the reference implementation. Cursors and control events round-trip, and the epoch
  past a refusal is above the old one and the newest a node named (R18).
- `test_model.py` (hypothesis `RuleBasedStateMachine`): the mesh, the producer's window and the
  reader's cursor, driven against fake nodes whose faults change between steps (down, silent
  after storing, unknown, rejecting, conflicting, lagging, damaged), each checked against a
  reference model after every step. Each model was shown to fail against a bug planted in the
  client.
- `test_fuzz.py`: every decoder of bytes from a node (batches, read answers, frame headers,
  owner answers, latest answers, cursors) against random and mutated corpus bytes. It never
  raises anything but this client's errors.
- `test_client.py`, `test_units.py`: the client against fake nodes in the process. They cover
  every ack status, an error frame, silence, a closed connection, a hello refused or too old,
  AppendMany's acks, the producer's window (lost connection, full window, refusal, still in
  flight, sent again with the same bytes), the epoch past a refusal (R18), quorum reads and
  positions, tails, feeds, latest, the delete rule, owners and the blocking client.
- `test_acceptance.py`: real `leader0-node` processes (`$LEADER0_NODE`), one test per scenario
  of [`scenarios.json`](../conformance/scenarios.json) (`test_c01_` to `test_c21_`). The faults
  are a node killed (SIGKILL) mid-request, a node stalled (SIGSTOP) with a producer's batch, a
  delete and an owner's append out, a peer down, and a refused token. C07 runs the codecs this
  client writes (none, zstd); it writes no lz4.

`tests/gateway` tests these against a fake gateway. Its live tests run only when
`LEADER0_BIN_DIR` names a directory holding `leader0-node` and `leader0-gateway-community`,
and the tests that encode only when the codec library is there (`ci.sh` builds it); both are skipped otherwise.
