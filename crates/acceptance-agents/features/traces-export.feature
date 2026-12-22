@export @otlp
Feature: What a tenant sends the gateway is exported as it sent it, its traces as tables
  A node's derived export (crates/cluster/tests/acceptance/features/export.feature) holds a class's events as
  the tenant sent them, though the gateway stores them encoded. Spans the gateway stored can be
  exported as an `otel_traces` table, which DuckDB queries by trace id and service name: every
  attribute a map (a convention's typed), events and links as columns, and log records found
  with their spans by trace and span id. The traces are two tables, `spans` and `messages`: each
  call's span names its messages by hash, in order, and each distinct message of a conversation
  is stored once a day, so a conversation's repeated history is stored once and rebuilt by a
  join. The examples of docs/QUERY-TRACES.md, the page that shows how to query them, run as
  printed against them.

  Scenario: Events a tenant appends through the gateway are exported as it sent them, though the gateway stores them encoded
    Given a 1-node cluster with 1 MiB segments
    And every node exports class "acme/*" to the export table every 200 ms
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme" appends 20 JSON events to stream "acme/orders" through the gateway's HTTP door
    And node 0 is killed and restarted
    Then within 60 seconds the export table holds stream "acme/orders"'s events as the tenant sent them, each once

  Scenario: OTLP traces export as an otel_traces table, queried by trace id and service name
    Given a 1-node cluster with 1 MiB segments
    And every node exports the gateway's spans as otel_traces, class "acme/*" to the export table every 200 ms
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When the OpenTelemetry Python SDK of service "checkout" exports 40 GenAI spans of conversation "chat-1" as tenant "acme"
    Then within 60 seconds DuckDB's delta_scan of the traces' table finds the exporter's span of no conversation by its trace id, and each of its 41 spans once by service "checkout"

  Scenario: A span's every attribute, its event, link and messages, and its log record, are in the otel_traces table
    Given a 1-node cluster with 1 MiB segments
    And every node exports the gateway's spans as otel_traces, class "acme/*" to the export table every 200 ms
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When the OpenTelemetry Python SDK of service "checkout" exports a GenAI span of conversation "chat-2" with more attributes, an event and a link, and a log record of its reply, as tenant "acme"
    Then within 60 seconds DuckDB's delta_scan of the traces' table reads the exporter's span by its trace id, with its attributes, event, link and messages, and its log record with its reply

  Scenario: DuckDB rebuilds each call of a conversation by joining its spans' message hashes to the messages table, each message stored once
    Given a 1-node cluster with 1 MiB segments
    And every node exports the gateway's spans as otel_traces, class "acme/*" to the export table every 200 ms
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When the OpenTelemetry Python SDK of service "checkout" exports conversation "chat-3" of 12 model calls, each sending the conversation so far, as tenant "acme"
    Then within 60 seconds DuckDB rebuilds each of conversation "chat-3"'s 12 calls from the spans and messages tables, and the messages table holds each of its 25 messages once

  Scenario: The query examples of docs/QUERY-TRACES.md run as printed against the exported traces, each answer right
    Given a 1-node cluster with 1 MiB segments
    And every node exports the gateway's spans as otel_traces, class "acme/*" to the export table every 200 ms
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When the OpenTelemetry Python SDK exports the agent runs docs/QUERY-TRACES.md queries, as tenant "acme"
    Then within 60 seconds docs/QUERY-TRACES.md's DuckDB, Polars, pyarrow and DataFusion examples, run as printed against the tables, give the answers those runs make

  Scenario: LangSmith's and OpenInference's spans, sent as docs/OTLP.md shows, are typed columns, and a log record of no id is its service's
    Given a 1-node cluster with 1 MiB segments
    And every node exports the gateway's spans as otel_traces, class "acme/*" to the export table every 200 ms
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When docs/OTLP.md's examples run as printed, and service "codex_cli_rs" exports a log record of no conversation and no trace, as tenant "acme"
    Then stream "acme/services/codex_cli_rs" holds that log record once as tenant "acme"
    And within 60 seconds DuckDB's delta_scan reads both examples' calls with their conversation, operation, model and tokens as columns, and the log record by its service
