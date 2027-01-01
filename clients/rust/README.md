# leader0-client

**Fast, durable event streaming with no leader to fail over.** These are the official clients for
[Leader0](https://github.com/aperiodic-io/leader0), a leaderless event broker. Send events, read
them back from any node, and pick up where you left off after a crash.

## Why use it

- **No duplicates.** Every event has a dedup id. A retry of the same batch is stored once. If two
  producer replicas send the same event, Leader0 drops the second copy, and when a failover lets
  both into the log, a `Consumer` (Rust or Go) still delivers it once within the dedup window,
  across node moves and a restart from its cursor. Its window goes by when each batch was
  accepted, a time every node keeps with it. Readers through the HTTP door get the write path's
  best effort. The window costs the consumer about 45 B per id, up to
  `DEDUP_MAX_ENTRIES` (1M, about 45 MB) or its nodes' `dedup_max_entries` if lower
  (`Consumer::set_dedup_max_entries`, Go `SetDedupMaxEntries`); past it `dedup_overflowed`
  counts the ids let go.
- **No lost acks.** An append is acknowledged only after 2 of 3 nodes hold it. A failed append
  is retried on another node automatically, and the retry is safe.
- **No leader election.** Any node accepts any write and serves any read. If a node dies, the
  client moves to another one and carries on.
- **Resume anywhere.** A reader's position (its cursor) is valid on every node. Commit it, crash,
  restart, and continue exactly where you were.
- **Latest value per key.** Compacted streams keep the newest value of every key, for state,
  configs and checkpoints.

## Pick a client

| Language | Connects to | Get it |
|---|---|---|
| **Rust** | the nodes directly (native protocol) | [below](#rust-quickstart) |
| **Go** | the nodes directly (native protocol) | [below](#go-quickstart) |
| **Python** | the nodes directly (native protocol), asyncio or blocking | [clients/python](../python/README.md) (`pip install leader0-client`) |

Use Rust, Go or Python when you run your own Leader0 cluster.

## Rust quickstart

Add the crate (pin a commit of this repository):

```toml
[dependencies]
leader0-client = "0.9"
tokio = { version = "1", features = ["full"] }
```

Write events, then read them:

```rust
use leader0_client::{Client, Start};

#[tokio::main]
async fn main() -> leader0_client::Result<()> {
    // The nodes to connect to. The client fails over between them.
    let client = Client::connect(&["tcp://node-0:7000", "tcp://node-1:7000"], "my-token")?;

    // Write: a stream name and a name for this writer.
    let mut producer = client.producer("orders", "checkout-service");
    producer.send(now_us(), b"order-1001", b"{\"total\": 42}"); // (time, dedup id, payload)
    producer.send(now_us(), b"order-1002", b"{\"total\": 17}");
    producer.sync().await?; // waits until every event sent so far is durable

    // Read: a consumer group starts at its last commit, or at the beginning the first time.
    let start = Start::Committed { or: Box::new(Start::Beginning) };
    let mut consumer = client.consumer("orders", "billing", start).await?;
    for event in consumer.poll(1 << 20).await? {
        println!("{}", String::from_utf8_lossy(&event.payload));
    }
    consumer.commit().await?; // next time, "billing" picks up from here
    Ok(())
}

fn now_us() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_micros() as u64
}
```

That's it. Send the same dedup id twice and a consumer gets it once. Kill a node and the same
code keeps working.

### The main pieces

| You want to | Use |
|---|---|
| Write events | `client.producer(stream, writer)`, then `send` and `sync` |
| Read events and resume after restarts | `client.consumer(stream, group, start)`, then `poll` and `commit` |
| Start reading from somewhere else | `Start::Beginning`, `Start::End`, `Start::Time(ms)` |
| Read from a cursor you saved yourself | `client.consumer_at(stream, cursor)` |
| Keep the newest value of each key | `producer.put(time, key, value)` on a compacted stream, read with `client.latest(stream)` |
| List or delete streams | `client.streams(prefix)`, `client.delete(stream)` |
| Own a stream: one writer, fenced by a newer one | `client.own(stream)`, then `append`; `told()` waits (best effort, `TOLD_WAIT`) until readers read the last append. A stream of an owned class (the cluster's list, `"owned"`) is claimed by a majority; any other stream's first claim needs every one of its nodes up, and later claims a majority. A stream a plain writer wrote is refused (`OwnerCode::Exists`) |

The types worth keeping around are `leader0_client::{LogId, Cursor, Error}`: a writer log's id, a
reader's position and what a call failed with (`Error::refused` says an owner was refused; a
producer's failed batches, below).

## Batching without linger

While any of a producer's appends is unanswered (`COALESCE_AT`), a `flush` does not send its
events as a batch of their own: they join one batch held, up to the batch limits (4,096 events,
1 MiB), which goes as soon as none is unanswered. A burst of `send` then `flush` with no linger
goes as a few large batches, not one per message; a `flush` with none unanswered goes at once. A batch, once
sent, never changes: a retry carries its very bytes. Each `flush` keeps its own outcome, told oldest
first as below: those that joined a batch are told after its first, acked with it or refused with
it. `in_flight` counts them as before; `MAX_IN_FLIGHT` counts the batches.

## When an append fails

A producer keeps up to 128 batches (8 MiB) in flight and tells you their outcomes oldest first,
through `flush` and `sync`. A batch's ack is told only once every batch before it has settled: one that has
not holds the acks of those after it (head-of-line, as Kafka's acks are). A failed batch is one of
three:

- **Refused** (`Error::append_refused`): nothing of it is stored, for example because its key was revoked,
  or because the node has promised the stream to an owner (including after a claim that later failed, until
  the stream is deleted; the ack is a bare `Rejected`), or because a node holds a newer epoch of its
  writer (another producer of the name, whose clock may be ahead of yours). The
  producer goes on in a new epoch of its writer: its clock's, and after a `Rejected` past the
  newest epoch of the writer that the stream's nodes that answer name, so a producer whose
  clock ran ahead does not shut it out until your clock catches up. The batches you sent after it in the old epoch
  are told refused too, even ones a node stored: they lie past its gap, and no reader reads them.
  Send their events again if you still may, under the same dedup ids or new ones: a copy stored
  past the gap is never read, and its ids leave the nodes' dedup windows once the writer's new
  epoch arrives.
- **Outcome unknown, not sent again** (`Error::outcome_unknown`): refused after an attempt whose outcome was not
  known, which may have stored it; or sent after such a batch in its epoch. The producer does not
  send it again, and goes on in a new epoch. Its events may be read once already, or never (past a
  gap): sending them again may store them twice. Which matters more is yours to decide.
- **Still in flight** (`Error::still_in_flight`): the oldest batch's outcome is unknown at its append deadline (no
  node settled it: every node down, or full). The producer sends it again in its place; call
  `sync` again to wait for it.

Every attempt carries the batch's very bytes, so a retry is stored once. Each round of attempts
over the nodes waits longer than the one before (25 ms, doubled to 1 s, with jitter), so a node
that answers "not now" is not flooded.


### Testing against a real cluster

Turn on the `testkit` feature to start a real Leader0 cluster, one to three `leader0-node`
processes on loopback, from your tests:

```toml
[dev-dependencies]
leader0-client = { version = "0.9", features = ["testkit"] }
```

```rust
use leader0_client::testkit::{Cluster, Options};
use serde_json::json;

let mut c = Cluster::new(
    Options::nodes(3)
        .up(&[0, 1]) // leave nodes 0 and 1 running, start node 2 later
        .stream("short/*", json!({"retention_bytes": 1 << 20}))
        .set("rpc_timeout_ms", json!(1000)),
)?;
let client = Client::connect(&c.nodes, &c.token)?;
c.start(2)?; // returns once node 2 is answering
c.stop(0)?;  // node 0 keeps its data for its next start
```

The nodes and their data are removed when the `Cluster` is dropped. The node binary is the one
`LEADER0_NODE_BIN` names, else `leader0-node` in the target directory of the test
(`cargo build -p leader0-cell --bin leader0-node` in this repository). It must be of the client's
own version.

## Go quickstart

The Go module is published from [aperiodic-io/leader0](https://github.com/aperiodic-io/leader0)
(its `clients/go` folder; a release is a tag `clients/go/vX.Y.Z`; Go 1.25 or later):

```sh
go get github.com/aperiodic-io/leader0/clients/go
```

```go
import leader0 "github.com/aperiodic-io/leader0/clients/go"

cl, err := leader0.Connect([]string{"tcp://node-0:7000", "tcp://node-1:7000"}, "my-token")

// Write
p := cl.Producer("orders", "checkout-service")
p.Send(timeUs, []byte("order-1001"), payload) // (time, dedup id, payload)
err = p.Sync(ctx) // waits until every event sent so far is durable

// Read, resuming from the group's last commit
c, err := cl.Consumer(ctx, "orders", "billing", leader0.Committed(leader0.Beginning()))
events, err := c.Poll(ctx, 1<<20)
err = c.Commit(ctx)
```

Compacted streams work the same way: `p.Put(timeUs, key, value)` to write and
`cl.Latest(ctx, stream)` to read the newest value of every key.

## Compatibility: move nodes and clients together

Each version of these clients is tested against one Leader0 build: the node of the same
commit, published as `ghcr.io/aperiodic-io/leader0:<version>`. From 0.10.0 a node and a
client read one batch format, and each refuses, by name, one that speaks an older protocol.
**Move your nodes and your clients together.**

## Contributing

These clients are developed with the node, in the same change as any protocol change they follow,
and tested against a node built from the same commit, in this repository: issues and pull
requests are welcome here ([CONTRIBUTING.md](https://github.com/aperiodic-io/leader0/blob/main/CONTRIBUTING.md)).

Running the tests here:

```sh
cargo build -p leader0-cell --bin leader0-node
cargo test -p leader0-client --all-features   # unit, property and model tests, and the node's
cd go && LEADER0_NODE=/path/to/leader0-node go test ./...
```

The Go tests start real `leader0-node` processes from the binary at `$LEADER0_NODE`. CI copies it
out of the published image.

## License

Apache-2.0
