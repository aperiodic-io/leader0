# Owned streams and forks

## Owned streams

A writer that **owns** a stream gives its events dense sequence numbers (0, 1, 2 and on), and a
writer that claims the stream later (a session resumed elsewhere) **fences** it: the first one's
next append is refused. That is what a session has when two replicas of an agent might both write
it. Claim with `Client::own` (Rust, Go and Python SDKs; TypeScript `client.own`), or `claim` over
the [HTTP door](QUICKSTART.md#owning-a-stream).

- Over the HTTP door an append may say the number it expects, and is refused if the stream is
  elsewhere.
- An owner's control events are a **checkpoint** (its state), a **handoff** note (advisory: it
  fences no one) and a **fork** event.
- Retention keeps the latest checkpoint and everything after it, so a stream that rarely
  checkpoints grows past its retention.
- A plain writer's batch of an owned stream is refused. A class can be marked owned
  (`"owned": true`), so that its streams are never written by a plain writer.
- A class with `extents`, `tier` or `compacted` takes no owner.

## Forks

A fork copies an owned stream's first `at` events into a new owned stream, then writes a fork
event at sequence number `at`:

```json
{"at":2,"from":"acme/session-7","type":"fork"}
```

The fork's own events go on at `at + 1`. It is a copy: the two streams share nothing afterwards,
and deleting one leaves the other. Use it to try a different turn, or to branch a session at any
point. To fork from a checkpoint at sequence number `n`, pass `at = n + 1`.

The node needs the [agents' build](SESSION-LOG.md#run-a-node-for-sessions)
(`leader0-node-single-agents`, one node: [not built](ARCHITECTURE.md#not-built-yet) on more): `leader0-node` refuses a fork by name.

```rust
use leader0_client::Client;
use leader0_client_agents::ClientExt;

let client = Client::connect(&["tcp://127.0.0.1:7000"], "tok-acme")?;

let mut owner = client.own("acme/session-7").await?;
owner.append(&[(1, b"a"), (2, b"b"), (3, b"c")]).await?;   // (event time, payload)

if let Some(mut fork) = client.fork("acme/session-7", 2, "acme/session-7-alt").await? {
    fork.append(&[(4, b"d")]).await?;                      // sequence number 3
    for (seq, event) in fork.read(0, 1 << 20).await? {
        println!("{seq} {}", String::from_utf8_lossy(&event));
    }
}
```

This prints `0 a`, `1 b`, `2 {"at":2,"from":"acme/session-7","type":"fork"}` and `3 d`. Go has
`Client.Fork(ctx, from, at, to)`; over the HTTP door it is `POST /v1/streams/<from>/fork` with
`{"at": 2, "to": "<to>"}` ([quickstart](QUICKSTART.md#fork-a-session)).

A fork asked again is safe:

- If the target already is this fork, the call returns `None` (and takes nothing over).
- A fork cut short (a timeout, a restart) goes on from where it got to.
- While it copies, readers of the target see a prefix of the fork.

A fork is refused when:

| Reason | When |
|---|---|
| `not_owned` | The source is not an owned stream |
| `beyond_end` | `at` is past the end of the source (the answer says how many events it has) |
| `conflict` | The target is a fork of the source at another point |
| `exists` | The target is some other stream |

A token needs to read the source and write the target.

**Cost.** A fork copies the events, so it takes time and disk in proportion to `at`.
