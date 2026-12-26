@router
Feature: The trace router delivers a tenant's spans to its destination
  A program that runs the gateway as a library starts the trace router with
  `leader0_router::spawn` (docs/TRACE-ROUTER.md; the gateway's binary does not start it). It
  reads the spans the OTLP door put on the tenant's route streams and sends them to the
  tenant's OTLP/HTTP destinations. Here the router runs as an operator's configuration sets it
  up, with nothing said of its retries, against a real node and a destination that listens.

  Scenario: A destination that refuses its first 9 sends gets every span once it takes them
    Given a 1-node cluster with 1 MiB segments
    And the route stream of tenant "acme" holds 3 spans
    When the trace router delivers tenant "acme"'s spans to a destination that answers 503 to its first 9 sends
    Then the destination takes the 3 spans, in order
    And the destination's dead letters for tenant "acme" are none

  Scenario: An event that does not decode is dead-lettered alone, and the spans beside it are delivered
    Given a 1-node cluster with 1 MiB segments
    And the route stream of tenant "acme" holds 3 spans, with an event that does not decode after the first
    When the trace router delivers tenant "acme"'s spans to a destination that answers 503 to its first 0 sends
    Then the destination takes the 3 spans, in order
    And the destination's dead letters for tenant "acme" are the event that does not decode alone

  Scenario: Spans whose commit goes unanswered are counted as delivered, once
    Given a 1-node cluster with 1 MiB segments
    And the route stream of tenant "acme" holds 3 spans
    When the trace router delivers tenant "acme"'s spans to a destination, and the node is frozen for 3 seconds as it takes them
    Then the router counts the 3 spans as delivered, once
    And the destination takes the 3 spans, in order
