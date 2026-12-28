# The Kafka listener (experimental)

`leader0-kafka` speaks enough of the Kafka wire protocol for a Kafka client to create topics,
produce, fetch, commit offsets and run a classic consumer group against Leader0's owned
streams. It is **experimental** and **off by default**: it is a binary of its own, which runs
only if an operator starts it, and nothing in the nodes changes when it does.

It is not a production path. Its scope is **a single externally fenced listener per prefix,
with untrimmed streams** (see "Operating limits"). The production blockers and the Kafka
features it does not have are listed below.

## Running it

```sh
cargo build --release -p leader0-kafka
./target/release/leader0-kafka kafka.json
```

```json
{
  "listen": "127.0.0.1:9092",
  "listen_metrics": "127.0.0.1:9093",
  "nodes": ["tcp://127.0.0.1:7000", "tcp://127.0.0.1:7001", "tcp://127.0.0.1:7002"],
  "node_token": "<a token of the nodes' that reaches the prefix>",
  "token": "<the password Kafka clients sign in with>",
  "prefix": "kafka-tenant/"
}
```

A client signs in with SASL/PLAIN: any username, the config's `token` as the password. Its
topics are under `prefix`: partition `p` of topic `t` is the owned stream
`{prefix}kafka/{t}/{p}`. The other settings (`leader0_kafka::Config`): `advertised_addr`
(the `host:port` that `Metadata` and `FindCoordinator` name, for a load balancer or a DNS
name), `tls` (`cert` and `key`: the listener speaks TLS alone), `inflight_bytes`,
`rpc_timeout_ms`, `max_conns`, `body_timeout_ms`, `write_timeout_ms` and `open_streams`.
Use TLS anywhere but loopback: the password crosses the network as it is.

Who may sign in is the edition's (`leader0_kafka::admit::Admission`). Core's (`Operator`) is the
config's one token for its one prefix, reading and writing, with no quota, rate or ledger. An
edition with tenants gives the listener its own: a token to a tenant's prefix and grant, every
write admitted or refused by the tenant's quota and rate (a Produce's records, a topic's catalog
record, a group's committed offsets and a producer id, each an append to its stream; refused, a
quota is `POLICY_VIOLATION` and the rate `REQUEST_TIMED_OUT`; a topic that exists is answered so
and charged nothing), a `ListOffsets` by timestamp held to the rate by what its scan reads
(`Admission::seek`: before the scan the tenant's debt is waited for, after it the bytes read are
charged, so a scan of a large partition makes the tenant's next requests wait), each admission
waited for before the partition or the group is taken, and every signed-in connection's
token checked again before each of its requests, so that a revoked key's connection is closed
at its next request. A grant may name the token its requests reach the nodes with
(`Grant::token`; the gateway's with `forward_tokens`), so that the nodes check, count and limit
the tenant themselves; without one, the listener's `node_token`. A prefix's topics and groups
are then held a token at a time: two tokens or keys of one prefix signed in at once are two
writers of its streams, as two listeners are.

## What it serves

| API | Versions | Flexible from |
|---|---|---|
| Produce | 3-9 | 9 |
| Fetch | 4-12 | 12 |
| ListOffsets | 1-6 | 6 |
| Metadata | 0-12 | 9 |
| OffsetCommit | 2-7 | |
| OffsetFetch | 1-5 | |
| FindCoordinator | 0-2 | |
| JoinGroup | 0-3 | |
| Heartbeat, LeaveGroup, SyncGroup | 0-2 | |
| SaslHandshake | 1 | |
| SaslAuthenticate | 0-2 | 2 |
| ApiVersions | 0-3 | 3 |
| CreateTopics | 0-6 | 5 |
| DeleteTopics | 0-5 | 4 (always refused, below) |
| InitProducerId | 0-2 | 2 |

These are the versions librdkafka 2.x, the Java client 3.x/4.x and franz-go pick from. A
request of any other API or version closes its connection, and is counted
(`leader0_kafka_closed_total{outcome="unsupported"}`). Before a client signs in the listener
serves ApiVersions and SASL alone. A request over 100 MiB (Kafka's `socket.request.max.bytes`), or over `inflight_bytes`, closes its
connection before its body is read.

Acks 1 and all wait for the same owned append (a majority of the stream's nodes); acks 0
answers nothing, and the connection waits for the append. The listener's streams
(`<prefix>kafka/*`: partitions, the catalog, offsets and producer ids) are owned streams:
give the cluster's list an owned class for them (`"owned": {"acme/kafka/*": true}`,
docs/ARCHITECTURE.md), and each is claimed by a majority, so a topic is created and produced
to with a node down. Without one, a stream no owner has held needs every one of its nodes for
its first claim (the fence-set rule): the listener claims each partition when it creates its
topic (`Tenant::claim_partitions`), and a partition whose claim failed then, and the offsets
and producer-id streams at their first use, fail with a node down (`KAFKA_STORAGE_ERROR`)
until it is back.
A connection's Produce requests are served together, up to 16 read ahead, and answered in the
order they came (the listener reads the next while the earlier are stored; any other request
waits for those before it). A request's partitions are stored together, and the batches that
arrive for a partition while its append is in flight are stored as one append, in the order
they came, each answered once that append is acknowledged by a majority: a partition has one
append in flight at a time, as before. A partition's record set over 4 MiB,
on the wire or decompressed, is refused (`MESSAGE_TOO_LARGE`); gzip, snappy (raw and xerial),
lz4 and zstd are read. Fetch answers uncompressed batches, and at least one record past a
partition's `max_bytes` (KIP-74). There are no fetch sessions (KIP-227): every partition is
answered every time.

## What it refuses

Every refusal is explicit: a setting a client relies on is never silently ignored.

| Request | Answer |
|---|---|
| CreateTopics with topic settings (`min.insync.replicas`, `retention.ms`, any) | 40 `INVALID_CONFIG` |
| CreateTopics with a replica assignment | 39 `INVALID_REPLICA_ASSIGNMENT` |
| CreateTopics with a replication factor other than 1 (or -1) | 38 `INVALID_REPLICATION_FACTOR` |
| CreateTopics of 0 or over 1024 partitions | 37 `INVALID_PARTITIONS` |
| DeleteTopics | 73 `TOPIC_DELETION_DISABLED`: a catalog tombstone alone would let a topic made again show the old records and offsets |
| InitProducerId with a transactional id, a transactional Produce, a FindCoordinator for a transaction coordinator, a control batch | 35 `UNSUPPORTED_VERSION` |
| An idempotent batch of an epoch other than 0 | 47 `INVALID_PRODUCER_EPOCH` |
| An idempotent batch of a producer id the prefix never gave | 59 `UNKNOWN_PRODUCER_ID` |
| Two batches with a producer identity in one record set | 35 `UNSUPPORTED_VERSION` |
| A codec number Kafka does not have | 76 `UNSUPPORTED_COMPRESSION_TYPE` |

## Production blockers

- **Fencing across several listeners.** Two listeners on one prefix fence each other's owners
  at every append (the owned stream's epoch), so no acknowledged record is lost or numbered
  twice, but neither sees the other's catalog, groups or producer ids: an operator runs one
  per prefix and fences the old one before starting another (below).
- **Retention-aware reads.** Earliest is offset 0 and the log start offset is 0: the partition
  streams, the catalog, the committed offsets and the producer ids must not be trimmed.
- **Cold replay costs.** The catalog and the committed offsets are read back whole by a
  prefix's first request after a start, a partition's producer history by its first idempotent
  write after a claim, and a timestamp seek scans the partition from 0 under its lock.
  Measured on small logs only (results/kafka.md).
- **Multi-node load and fault validation.** The measurements are of one node on loopback; the
  fault scenarios (a node down, a coordinator restarted, the listener killed) run on three
  nodes, but no load, partition or long fault run has.

## Not supported

Transactions and exactly-once processing, log compaction, static group membership, producer
epoch rollover (epoch 0 alone), and Kafka's ISR semantics (`acks=all` waits for a majority of
the stream's nodes, not every in-sync replica; one virtual broker, no leader election, no
replica placement). Also: the new consumer group protocol (KIP-848), automatic topic creation,
topic configuration and its read-back, fetch sessions, and `ListOffsets` by largest timestamp
(v7).

## Operating limits and recovery

- Run exactly one listener per prefix. Before starting a replacement, stop the old process and
  make sure it cannot reconnect: a network partition needs external fencing. Restart with the
  same prefix, token and advertised address. Restrict native writes to the prefix's `kafka/`
  streams, and keep every partition and internal stream untrimmed.
- Producer ids are positions in the prefix's allocation log (`{prefix}kafka/__producer_ids`),
  at epoch 0, one idempotent batch per partition per request. A byte-identical retry within a
  producer's last five batches on a partition gets its original offset, across a restart too: a
  claim reads the partition's identities back from its log. A new producer id does not
  deduplicate business events. An idempotent batch's first record carries 51 bytes more (its
  identity and a SHA-256 of the batch) in a version-2 envelope; a listener that reads
  version 1 alone refuses it loudly.
- Classic dynamic groups, a session of 1 to 300 seconds, the leader's assignment. Per prefix
  at most 256 groups, 128 members a group, 16 protocols a member and 128 KiB for a group's
  subscriptions and for a sync's assignments. Membership is in memory: after a restart every
  consumer rejoins. A standalone commit (generation -1, no member) is taken only by a group
  with no members. Committed positions, their metadata and leader epochs survive restarts.
- `inflight_bytes` counts incoming frames alone; decoded records and answers take more.
  `open_streams` bounds idle partition claims: one put out is taken over again by its next
  request, and a cold claim reads its producer history on its first idempotent write, so
  frequent eviction shows in tail latency.

## Formats

The listener stores, in owned streams:

- a record as an **envelope** (version 1: the timestamp, the key and the value, nullable, and
  the headers in order, duplicates kept); an idempotent batch's first record in a **version-2
  envelope** that wraps it with the batch's identity. Any other version is refused.
- the topic catalog and the committed offsets as JSON entries; an offset entry of version 2
  keeps the commit's metadata and leader epoch, one of no version the offset alone. Any other
  version fails the prefix's requests loudly rather than serving a catalog with a topic missing.

## Checking it with a client

`bench/kafka` holds the checks run with confluent-kafka-python 2.16.2 (librdkafka 2.16.0) and
how to run them (`bench/kafka/run.sh`): the librdkafka smoke, the three-consumer group smoke
and the producer measurement. results/kafka.md has what they gave. They check one client's
configurations on loopback, not Java, Connect, Streams or a fleet's compatibility.
