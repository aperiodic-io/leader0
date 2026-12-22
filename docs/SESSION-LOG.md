# leader0 as a durable log of agent sessions

One stream per agent session. Every model call, tool call and state change is an event, appended
durably and read live or later, from any position, for as long as the stream's retention says.
leader0 stores and serves the log. Dashboards, search and evals are other tools' work; the
[exports](#exports) feed them.

| | |
|---|---|
| Unit | A session stream, created by its first append, named `<prefix>/<session>` |
| Scale | Many streams, most of them idle: an idle stream leaves RAM and is a summary on disk until it is used again |
| Writers | One or a few per session (the agent, its tools, a gateway); [owned streams](#owned-streams-and-forks) give one writer a stream-level order |
| Readers | A live tail (a UI, a second device), a resumed reader (a reload), a replay or an export |
| Retention | By class, and a delete on request |

This page is about one node, reached with the [SDKs](../clients). For clients with no SDK (`curl`,
a browser's backend), see the [quickstart](QUICKSTART.md) of the HTTP door.

## What a node promises

- An append is acknowledged only once its bytes are on the node's disk (`fdatasync`).
- A byte-identical retry is stored once.
- A stream never serves a batch older than its class's age limit, and keeps what its class
  retains whatever other streams write, as long as what all streams retain fits the node's cap.
  Past the cap, the cap wins and cuts streams by their share, counted in `/metrics`.
- A token reaches only the streams under its prefixes.
- A deleted stream stays deleted, across restarts and retries. A delete is logical: the bytes
  leave the disk when the node rewrites or drops their segments
  (`delete_within_ms`, a week by default).

## Run a node for sessions

The session features that the broker itself has to know (context extents, forks, the traces
export) are in the agents' build of the node, `leader0-node-single-agents`. It reads the same
config as `leader0-node`.

```sh
cargo build --release -p leader0-node-agents
target/release/leader0-node-single-agents init --dir sessions
```

`init` writes `sessions/node-0.json` and `sessions/cluster.json`. Add to `node-0.json`:

```json
"peer_token": "another-secret",
"tokens": [{"token": "tok-acme", "prefixes": ["acme/"]}],
"streams": {
  "acme/*": {"retention_ms": 2592000000},
  "acme/scratch/*": {"retention_ms": 3600000},
  "acme/context/*": {"extents": true, "retention_ms": 2592000000}
},
"listen_metrics": "127.0.0.1:9464"
```

```sh
target/release/leader0-node-single-agents serve --config sessions/node-0.json
```

On several nodes the agents' build is `leader0-node-core-agents`, which takes `leader0-node`'s
commands:

```sh
cargo build --release -p leader0-cluster --features agents --bin leader0-node-core-agents
target/release/leader0-node-core-agents init --dir sessions --nodes 3
```

## Append, read, delete

With the [Python client](../clients/python) (`pip install clients/python`; every SDK has the
same calls):

```python
import time
from leader0_client import Start
from leader0_client.sync import Client

with Client(["tcp://127.0.0.1:7000"], "tok-acme") as c:
    now = lambda: time.time_ns() // 1000
    p = c.producer("acme/session-42", "agent")
    p.send(now(), b"evt-1", b'{"role":"user","content":"hi"}')
    p.sync()                                   # acknowledged: on disk
    r = c.consumer("acme/session-42", "ui", Start.BEGINNING)
    for e in r.poll():
        print(e.payload)
    r.commit()
    print(c.streams("acme/"))
    c.delete("acme/session-42")
    print(c.streams("acme/"), c.deleted_below("acme/session-42") > 0)
```

A reader's cursor resumes where it stopped, after a reload or a restart of the node: commit it
to a reader group, or keep it and open a consumer at it (`consumer_at`). A live tail opens from
the same cursor (`tail`).

## Retention: stream classes

A `streams` key ending in `*` is a **class**: it configures every stream whose name starts with
what is before the `*`. A stream's own entry wins, else the longest matching class. A class of
millions of idle streams costs nothing per idle stream; an idle stream is trimmed when it is next
read, before anything is served. See
[stream classes](ARCHITECTURE.md#stream-classes-retention-for-streams-no-config-names).

## Access: scoped tokens

`tokens` confine a holder to stream prefixes and to `read` or `write` (both by default). A
config with `tokens` also needs a `peer_token`, or the node refuses to start. The `token` that
`init` wrote reaches every stream: keep it to yourself. End each prefix with `/`: `acme` also
reaches `acme/...` and `acme.x`, though not `acme-corp/...`. See
[scoped tokens](ARCHITECTURE.md).

A token may carry `append_bytes_per_s`: past one second's worth, its appends wait, and are
refused when the wait would be too long. It keeps one writer of large events from delaying its
neighbours ([fair shares](ARCHITECTURE.md#fair-shares-an-append-rate-per-token)).

## TLS

Give the node `"tls": {"cert": "...", "key": "..."}` and dial it as `tls://host:port`. The files
are read again when they change. See [TLS](ARCHITECTURE.md#tls).

## Large events

A batch is at most 8 MiB. A producer and a consumer that are both `set_chunked` (Rust SDK) carry
an event up to 256 MiB as several events of the stream and put it back together. See
[events larger than a batch](ARCHITECTURE.md#events-larger-than-a-batch).

## Re-sent context stored once

Every request of an agent repeats the conversation so far. A class with `"extents": true` takes
**context extents**: each event is stored as what it adds to the events before it, and is rebuilt
byte for byte when read. In the Rust SDK, add `leader0-client-agents`:

```rust
use leader0_client::{Client, Start};
use leader0_client_agents::{ConsumerExt, Extents, ExtentsReader, ExtentsWriter, ProducerExt};

let client = Client::connect(&["tcp://127.0.0.1:7000"], "tok-acme")?;

let mut p = client.producer("acme/context/s1", "agent").with_hook(ExtentsWriter::default());
p.set_extents(Some(Extents::default()));
p.send(1, b"", b"system prompt, turn 1");
p.send(2, b"", b"system prompt, turn 1, turn 2");
p.sync().await?;

let mut c = client
    .consumer("acme/context/s1", "ui", Start::Beginning)
    .await?
    .with_hook(ExtentsReader::default());
c.set_extents(true);
for event in c.poll(1 << 20).await? {
    println!("{}", String::from_utf8_lossy(&event.payload));
}
```

What it asks of you:

- Every producer and consumer of the stream uses it. A consumer that does not sees encoded bytes.
- No dedup ids and no compaction on the class. The node refuses them.
- After a failed append the producer sends nothing more: make a new one.
- The class is kept by age (no `retention_bytes`), and a trim keeps whole arenas, so an event
  may be kept up to one arena longer than the limit.
- A writer log idle close to the class's age limit is closed to appends: make a new producer.

One event can also be rebuilt by the node for a reader that holds none of the context
(`ClientExt::event`), within 16 MiB an event and 64 MiB a chain.

## Owned streams and forks

A writer that **owns** a stream numbers its events 0, 1, 2 and on, and a later claim fences it.
An owned stream can be forked at any event into a new stream. See [forks](FORKS.md). An extents
class takes no owner.

## Exports

A node writes the streams of a class with `"export": true` as Parquet in a Delta Lake or Apache
Iceberg table ([export formats](EXPORT-FORMATS.md)). For OpenTelemetry spans, see
[query agent traces](QUERY-TRACES.md). A class can also be tiered to an object store and read
back through the node ([architecture](ARCHITECTURE.md)).

## Limits

- One node, one disk: an acknowledged event is as durable as that disk. The off-node copy is the
  archive, a tiered class or an export.
- `/metrics` is a separate listener with no token: bind it where only your scraper reaches it.
- Tokens are read when the node starts: to rotate one, restart with the old and the new, then
  with the new.
- Replication and failover need a cluster of nodes ([architecture](ARCHITECTURE.md)). The session
  features of the agents' build are described here for one node.
