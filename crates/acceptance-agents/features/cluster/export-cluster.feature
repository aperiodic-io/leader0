@cluster @export
Feature: A cluster exports what its gateway stored, each stream by its archiver
  A cluster archives each stream from one of its nodes, the first of the stream's list whose
  heartbeat in the object store is fresh, and that node exports it: whichever nodes archive the
  gateway's streams, one table holds each event once, as the client sent it. Spans the gateway
  stored are exported as an `otel_traces` table, which DuckDB queries by trace id and service.

  Scenario: Events a tenant appends through the gateway are exported as it sent them, though the gateway stores them encoded
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    And every node exports class "acme/*" to the export table every 200 ms
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme" appends 20 JSON events to stream "acme/orders" through the gateway's HTTP door
    Then within 60 seconds the export table holds stream "acme/orders"'s events as the tenant sent them, each once

  @otlp
  Scenario: OTLP traces export as a tenant's otel_traces table, queried by trace id and service name
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    And every node exports the gateway's spans as otel_traces, class "acme/*" to the export table every 200 ms
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When the OpenTelemetry Python SDK of service "checkout" exports 40 GenAI spans of conversation "chat-1" as tenant "acme"
    Then within 60 seconds DuckDB's delta_scan of the traces' table finds the exporter's span of no conversation by its trace id, and each of its 41 spans once by service "checkout"
