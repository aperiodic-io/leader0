@cluster @otlp
Feature: An agent's GenAI traces, exported over OTLP/HTTP, fill its conversation's stream
  An agent instrumented with OpenTelemetry exports its spans to the gateway's `/v1/traces`,
  as it would to any collector, with its tenant's token. A span with a
  `gen_ai.conversation.id` is stored in that conversation's stream under the tenant's prefix,
  a span of no conversation in its trace's (`traces/<trace id>`), each as JSON with all it was
  sent: its GenAI fields, every other attribute, its events and links, and its messages as one
  list in and one out. Log records exported to `/v1/logs` are stored in their trace's stream
  (their conversation's, if they name one themselves), with the trace and span ids that join
  them to their span. An exporter retries what it was told to, and what it did not hear
  back about: no span or log record is stored twice.

  Scenario: The OpenTelemetry Python SDK fills a conversation's stream through a node's death, each span once
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When the OpenTelemetry Python SDK exports 200 GenAI spans of conversation "chat-1" as tenant "acme" through a network that loses every 4th answer, and the node the gateway writes stream "acme/chat-1" to first is killed while it does
    Then stream "acme/chat-1" holds each of the exporter's spans once as tenant "acme", with its GenAI fields, every other attribute and its messages
    And the network lost at least one of the gateway's answers, which the exporter sent again
    And the exporter's span of no conversation is in its trace's stream under "acme/" as tenant "acme"
    When the killed node is started
    Then stream "acme/chat-1" holds each of the exporter's spans once as tenant "acme", with its GenAI fields, every other attribute and its messages

  Scenario: A conversation claimed on three nodes, with no event yet, has its spans refused for good, and the batch's others are stored
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When client "a" claims stream "acme/owned" over HTTP as tenant "acme", holding every event acknowledged
    And an exporter sends a batch of a span of conversation "owned" and a span of conversation "free" as tenant "acme", twice
    Then each time it is told that 1 span is refused, as "acme/owned" has an owner
    And stream "acme/free" holds its span once as tenant "acme"
