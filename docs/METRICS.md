# Metrics

The node's series are described where what they measure is: docs/ARCHITECTURE.md. This file
holds the series of the processes beside the nodes.

## The Kafka listener (experimental)

`leader0-kafka` serves these at its `listen_metrics` address (`GET /metrics`, Prometheus text),
none if the config gives no address (docs/KAFKA-COMPATIBILITY.md).

| Metric | Type | What it counts |
| --- | --- | --- |
| `leader0_kafka_connections` | gauge | Connections open now |
| `leader0_kafka_connections_total` | counter | Connections accepted |
| `leader0_kafka_requests_total{kind}` | counter | Requests by API (`produce`, `fetch`, `metadata`, ..., `other` for an API it does not know) |
| `leader0_kafka_errors_total{kind,outcome}` | counter | Error codes answered, by API and code (`outcome`: `corrupt_message`, `sasl_authentication_failed`, ...), a partition's included |
| `leader0_kafka_received_bytes_total`, `leader0_kafka_sent_bytes_total` | counter | Request bytes read and answer bytes written, length fields included |
| `leader0_kafka_closed_total{outcome}` | counter | Connections the listener closed, by why: `unauthenticated` (a request before signing in, or a token no longer taken), `auth_failed`, `unsupported` (an API or version not served), `malformed`, `oversized` (a length over the limit), `overloaded` (no room in `inflight_bytes` within `body_timeout_ms`), `slow_request` (a body not sent within it), `idle_unauthenticated` |

A rise in `closed_total{outcome="unsupported"}` is a client that needs what the listener does
not serve: its log names the client, the API and the version.
