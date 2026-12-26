# The agent trace router

The router takes the spans the [HTTP door](QUICKSTART.md) receives over OTLP and delivers them to
OTLP/HTTP destinations: a collector, or a tracing backend with an OTLP endpoint. It can keep a
share of the traces, send only the spans that match, and redact them on the way out. Ingest and
delivery are separate, so a slow or dead destination does not slow ingest.

**Status.** The router is a library ([`leader0-router`](../crates/router)). The gateway binary does
not start it, and refuses a config with a `router` section. A program that runs the gateway as a
library starts it with `leader0_router::spawn`.

## How it works

1. A span the OTLP door accepts is appended to its session stream, and also to one of the
   **route streams** `_route/<name>/<shard>`. The door answers 200 only once both hold it. The
   shard is chosen by the trace id, so one trace's spans stay in one shard, in order.
2. One worker for each destination and shard reads the route stream with its own reader group
   (`route:<destination>`) and sends batches as protobuf OTLP traces.
3. The group is committed past a batch only once the destination took it, or the batch was
   written to the destination's **dead letters**. An event that does not decode is dead-lettered
   alone; the rest of its batch is sent.

`<name>` is a token's first stream prefix without its `/`: a token writing under `acme/` is
routed by the entry `acme`. A token's prefixes never reach `_route/`, so a client cannot write
around the redaction or read the route streams.

Only traces are routed. Logs are not.

## Configure it

The `router` section of the gateway's config:

```json
"router": {
  "shards": 4,
  "secrets_file": "/etc/leader0/router-secrets.json",
  "listen_metrics": "127.0.0.1:9465",
  "prefixes": {
    "acme": {
      "destinations": {
        "honeycomb": {
          "otlp_http": "https://api.honeycomb.io/v1/traces",
          "headers": {"x-honeycomb-team": "${secret:acme/honeycomb}"}
        }
      },
      "routes": [
        {
          "match": {"service.name": ["support-agent", "billing-agent"]},
          "to": ["honeycomb"],
          "sample": 0.25,
          "redact": {"content": "drop", "patterns": ["email"]}
        }
      ]
    }
  }
}
```

The keys of `prefixes` are the `<name>`s above.

| Field | Default | What it is |
|---|---|---|
| `shards` | 4 | Route streams for each name, 1 to 256 |
| `secrets_file` | none | A JSON object of secrets, `{"acme/honeycomb": "..."}`. Read at each send, so a change needs no restart |
| `allow_private` | `false` | Also allow destinations on private, loopback and link-local addresses, and plain HTTP |
| `listen_metrics` | none | Serve `GET /metrics` here |
| `destinations.<name>.otlp_http` | required | The traces URL, ending in `/v1/traces` at most backends |
| `destinations.<name>.headers` | none | Sent with each request. `${secret:<name>/<secret>}` puts a secret in |
| `destinations.<name>.batch.max_bytes` | 1 MiB | The most route stream bytes one send takes (a larger span goes alone) |
| `destinations.<name>.retry.max_attempts` | 20 | Sends before a batch is dead-lettered: with the default backoff, 5 to 11 minutes of waits, plus the time the sends take |
| `destinations.<name>.retry.max_backoff_ms` | 60000 | The longest wait between two sends |
| `destinations.<name>.retry.timeout_ms` | 10000 | How long one send waits for an answer |

Names are 1 to 32 characters of `a-z`, `0-9` and `-`. A secret a destination uses must start with
its own entry's name. A config that does not hold these rules stops the start.

Give the route streams a retention on the node, as a [stream class](SESSION-LOG.md#run-a-node-for-sessions)
on `_route/*`. It is how long an undelivered span is kept, and it also bounds the lease streams
(one small event every 2 seconds for each destination and shard) and the dead letters. Set
retention only: the class must not set `extents`, `tier` or `compacted`, because the leases are
owned streams, which such a class refuses, and then nothing is delivered.

### Routes

With no `routes`, every span goes to every destination as it was sent. With routes, a span goes to
a destination only if a route that lists it `to` there matches and keeps the span.

- `match`: each attribute it names must equal the value, or one value of a list. The span's own
  attribute is read first, else its resource's (`service.name`).
- `sample`: the share of traces kept, 0 to 1 (default 1). The choice is made from the trace id, so
  a trace is kept or dropped whole, and a lower share keeps a subset of a higher one.
- `redact.content: "drop"`: removes the messages, system instructions and tool definitions
  (`gen_ai.input.messages`, `gen_ai.output.messages`, `gen_ai.system_instructions`,
  `gen_ai.tool.definitions`, `gen_ai.prompt`, `gen_ai.completion`) and the message content of events.
- `redact.attributes`: names of attributes to remove.
- `redact.patterns`: regular expressions, or `email` and `credit_card`, masked as `[REDACTED]` in
  every string value, the span name, the status message and event names (attribute keys are left
  as sent). With `"with": "hash"` and `"key": "acme/<secret>"`, a keyed hash replaces the match
  instead, so equal values stay joinable.

If several routes send one span to one destination, it gets the strictest of their redactions.
Redaction happens at delivery: the session stream and the route stream keep the span as it was sent.

## Delivery

- **At least once.** A batch whose answer is lost is sent again. Every send carries an
  `Idempotency-Key` header that is the same for the same batch.
- A 2xx takes the batch. A 429, a 408, a 3xx, a 5xx, a timeout or no answer is retried with backoff
  (from 100 ms, doubling), the position held. Any other 4xx, or `max_attempts` sends, dead-letters
  the batch to `_route/<name>/dead/<destination>` with the reason and the request (base64).
- A batch that is retried holds back the rest of its destination's shard. Keep the route stream's
  retention well above the longest a destination may be down: with the defaults, one batch is
  retried for 5 to 14 minutes.
- Once a batch is delivered, the worker commits its position, and asks again until a node says it is
  stored, however long none answers or they do not know. It then counts the batch. A worker that
  stops, loses its lease or is refused the commit 150 times (some five minutes; any other error is
  a refusal) before that starts again without the count: the batch is sent again and counted, or,
  if the commit had landed, is in no count. While nodes go on refusing the commit, the batch is
  sent again about every five minutes, uncounted.
- An event of the route stream that does not decode is dead-lettered with its own reason. The
  other events of its batch are delivered.
- A secret missing from the secrets file holds the batch. Nothing is dead-lettered for it.
- A new destination starts at the start of what the route stream still retains.
- Two gateways may run the same config: a lease, held in a stream, lets one deliver each
  destination and shard. A worker waits 10 seconds with no heartbeat before it takes a lease,
  so delivery starts about 10 seconds after a start, also when the lease's stream was
  deleted before. A worker whose heartbeat is not answered takes its lease anew before its next
  send, which takes as long, and counts the attempts of a batch from the first again. Of the
  workers that find a lease free together, one takes it; the others wait a random moment and
  watch again.
- Destinations must be `https` and resolve to public addresses unless `allow_private` is set.
  Redirects are not followed, and proxy environment variables are ignored.

## Metrics

At `listen_metrics`, each with `prefix` (the `<name>`) and `destination` labels:

| Metric | What it counts |
|---|---|
| `leader0_router_spans_total{outcome}` | `delivered`, `filtered` (no route sent it here), `dead_lettered` |
| `leader0_router_requests_total{code}` | Sends by answer: `2xx`, `4xx`, `429`, `5xx` (any other status), `none` |
| `leader0_router_lag_seconds` | Age of the oldest span not yet delivered and committed |
| `leader0_router_leases` | Shards this process holds |

## Limits

- No sampling by a whole trace's content (errors, latency). `match` picks spans one by one: a
  matching span does not bring its parents.
- No replay of a destination from an earlier position, and no count of spans that retention
  removed before delivery.
- No per-destination mapping of attribute conventions.
