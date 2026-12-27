# leader0-client for C (libleader0-client)

A C11 client for Leader0's native protocol: the same wire, batches and retry rules as the Rust
and Go SDKs, written natively (no FFI, no Rust toolchain). It needs libc and POSIX sockets;
TLS (OpenSSL) and zstd batches (libzstd) are optional, taken when the build finds them.

```sh
cmake -S clients/c -B build && cmake --build build && cmake --install build
cc app.c $(pkg-config --cflags --libs leader0-client)   # #include <leader0.h>, -lleader0-client
```

The library, its pkg-config module and its CMake package (`find_package(leader0-client)`, target
`leader0::leader0`) are `leader0-client`, every SDK's name; the header is `leader0.h`.

A release's sources are `leader0-client-c-<version>.tar.gz` on its
[GitHub release](https://github.com/aperiodic-io/leader0/releases), checked by its `SHA256SUMS`:
the same build from the tarball's directory (`cmake -S leader0-client-c-<version> -B build`).

| CMake option | Default | |
|---|---|---|
| `LEADER0_TLS` | `AUTO` | `tls://` nodes, by OpenSSL. `ON` requires it, `OFF` leaves it out (a `tls://` node is `L0_UNSUPPORTED`) |
| `LEADER0_ZSTD` | `AUTO` | PCZ7 batches (every Go and Rust producer's default), by libzstd. Without it a zstd batch read is `L0_UNSUPPORTED`; a producer writes PCB4 |
| `LEADER0_SANITIZE` | `OFF` | ASan and UBSan |
| `LEADER0_FUZZ` | `OFF` | the libFuzzer targets (clang) |

`l0_features()` says what a build has.

## Use

```c
#include <leader0.h>

const char *nodes[] = {"tcp://10.0.0.1:7000", "tcp://10.0.0.2:7000", "tcp://10.0.0.3:7000"};
l0_client *c;
l0_connect(nodes, 3, token, NULL, &c);

/* a producer: a writer log of the stream at a new epoch; a dedup id an event */
l0_producer *p;
l0_producer_new(c, "raw.trades.x", "feed-a", &p);
l0_producer_send(p, time_us, "trade-1", 7, payload, payload_len);
l0_producer_flush(p);                       /* sent; up to 128 batches wait for acks at once */
if (l0_producer_sync(p) != L0_OK) fprintf(stderr, "%s\n", l0_errmsg(c)); /* every one acknowledged */

/* a reader group, from its committed position */
l0_consumer *r;
l0_events ev = {0};
l0_consumer_open(c, "raw.trades.x", "archiver", L0_START_COMMITTED_OR_BEGINNING, 0, &r);
while (l0_consumer_poll(r, 1 << 20, &ev) == L0_OK && ev.n)
    for (size_t i = 0; i < ev.n; i++) handle(&ev.ev[i]);
l0_consumer_commit(r);

/* a live feed from there: on any error, open another from l0_tail_cursor(t) */
l0_tail *t;
l0_tail_open(c, "raw.trades.x", l0_consumer_cursor(r), &t);
while (l0_tail_next(t, 1000, &ev) != L0_IO) ...;
```

[`examples/produce.c`](examples/produce.c) and [`examples/consume.c`](examples/consume.c) are
whole programs. The header documents every call.

| | |
|---|---|
| Appends | `l0_append` (a batch of an identity you choose: stream, writer, epoch, first sequence), `l0_append_many` (several, one AppendMany frame a node, an ack each), `l0_producer_*` (numbers its log; `flush` sends without waiting, up to 128 batches out at once on connections of its own, and `sync` flushes what is buffered, then waits for each, oldest first; a batch unknown at its deadline is kept, the oldest still, and sent again, the same bytes) |
| Reads | `l0_consumer_*` (from the beginning, the end, a time, a group's position; caught up only when enough of the stream's nodes say so), `l0_position`, `l0_rewind`, `l0_tail_*`, `l0_follow_*` (a live feed of a set of streams, a part on each stream's preferred node, changed while it runs) |
| Streams | `l0_latest` (a compacted stream, merged from enough nodes), `l0_streams`, `l0_delete`, `l0_deleted_below` |
| Owned streams | `l0_own`, `l0_takeover`, `l0_owner_*` (append with the number expected, checkpoint, handoff, read, told; a takeover fences the owner before) |

## How it behaves

- **Routing.** A stream's requests go first to its preferred node, `xxh3(stream) % nodes`, as
  every SDK picks it; a failed append goes to the next node, the same bytes (a retry the node
  takes as a duplicate), with backoff after each round, until `append_deadline_ms` (30 s).
  Reads ask the stream's nodes as a node lists them (`nodes`), the one read last first.
- **Errors.** Every call returns an `l0_status` and leaves why in `l0_errmsg(client)`. They
  name what the other SDKs' errors name:

  | C | Go | Rust |
  |---|---|---|
  | `L0_REFUSED` | `ErrRefused` | `Error::append_refused()` |
  | `L0_OUTCOME_UNKNOWN` | `ErrOutcomeUnknown` | `Error::outcome_unknown()` |
  | `L0_OLD_PROTOCOL` | `ErrOldProtocol` | the hello's protocol error |
  | `L0_CLOSED` | `ErrClosed` | |
  | `L0_REFUSED` + `l0_owner_refusal` "fenced" / "deleted" | `*Refused` | `Error::refused()` |

- **A producer refused** (`L0_REFUSED` from a flush or sync) is told so once, of the refused
  batch and every later one of its epoch still in flight (they lie past its gap, never read), and
  goes on in a new epoch from 0: what is sent after is acknowledged there. That epoch is past the
  clock and the refused one, and, when a node's fence refused the batch (an epoch below the
  newest of its writer there: a producer of the writer whose clock ran ahead), past the newest
  epoch of the writer the stream's nodes that answer `ends` name, so a clock behind another
  producer's does not shut it out (rules R9 and R18 of [`../ARCHITECTURE.md`](../ARCHITECTURE.md)).
- **Threads.** Every call is synchronous; a client, and what it made, is one thread's. Give each
  thread its own client: a node serves many connections.
- **The leader the nodes name.** Where nodes say whom they follow, a producer's appends move off a
  node that went silent or was cut off to the leader another names (rule R21), while the caller
  flushes or syncs: between its calls nothing runs. A host's name is looked up in a call that blocks.
- **Not here (yet)**, which the Go and Rust SDKs have: a producer's coalescing of flushes into
  one batch while acks are out, a reader's dedup window of ids it delivered, the fold of a cursor
  of more than 1024 writer logs (past 4096 a poll is refused), and a producer's lz4 (PCZ6
  batches read).

## Tests

```sh
cmake -S clients/c -B build -DLEADER0_SANITIZE=ON -DCMAKE_C_COMPILER=clang
cmake --build build && (cd build && LEADER0_NODE=$PWD/../target/release/leader0-node ctest)
clients/c/ci.sh          # what CI runs: sanitizers, valgrind, libc alone, coverage floors, C++, pkg-config, fuzz
clients/c/fuzz/run.sh 60 # the fuzz targets, a minute each
```

- `test_wire`: the shared golden corpus (`clients/fixtures`): every batch format reads as its
  entry says, today's encoder writes Rust's and Go's bytes, frames and control requests byte
  for byte, answers, xxh3 and dedup keys.
- `test_props`: property and model tests, seeded (`L0_SEED` replays one): batches round-trip and
  refuse any flipped bit or cut; a read's batches against a reference of what a cursor takes;
  JSON; LZ4 blocks; the merge of nodes' newest values against a reference; xxh3 against the
  reference implementation at a length of each of its branches; a producer's epoch after a
  refusal (`epoch_after_refusal`); when a home is left (`conformance/follow.json`).
- `test_client`: the client against fake nodes in the process: every ack status, a node's
  error, silence, a closed connection; AppendMany's acks; quorum reads; tails; deletes; owners;
  a producer refused going on in a new epoch (`producers`, `producer_refused_in_a_flush`), past
  its writer's newest epoch when a node's fence refused it (`producer_fenced`).
- `test_follow`: producers against nodes in the process that freeze, babble, die, are cut off, come back and
  name a leader (rule R21), each fault alone and drawn at random, with the library's clock set on and
  its allocations failing. `test_follow <part of a name>` runs some.
- `test_lane`: what a node's frames may hold, whatever their ids and bodies, over the client's own
  functions with no node (`fuzz/fuzz_lane.c`, seeded, `L0_SEED`); and that a read of a feed ends in its
  time, whatever the node sends.
- `test_acceptance`: real `leader0-node` processes (`$LEADER0_NODE`): a round trip with a
  committed position resumed through another client, large events, a token refused, replicas'
  duplicates dropped, an owned stream taken over and the old owner fenced, a producer behind a
  clock ahead refused once and acknowledged past it (`clock_ahead`, conformance C21), a node
  killed mid-append, a tail across its node's restart, a producer's window across its node's kill, a
  feed of a set of streams across a node's kill, and a cluster over TLS.
- `fuzz/`: libFuzzer targets for every decoder of bytes from a node (batches, a read's
  answers and frames, JSON answers, the newest values' merge), seeded from the corpus.
