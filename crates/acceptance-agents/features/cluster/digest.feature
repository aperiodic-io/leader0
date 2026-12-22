@cluster @digest @http
Feature: A tenant proves a stream's history has not changed
  A tenant saves a stream's digest: a SHA-256 chain a writer log over its events, and a root
  over the chains (docs/DIGEST.md). Later, `leader0 verify` reads the events itself and
  recomputes the chains, trusting nothing the service says of them. The stream may have grown
  since: what the digest covers must still be its start.

  Scenario: A digest saved verifies after the stream grows and a node is killed
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When a client with no SDK posts a session of 40 requests to stream "acme/audit" as tenant "acme"
    And tenant "acme" saves the digest of stream "acme/audit", covering 40 events
    And a client with no SDK posts a session of 100 requests to stream "acme/audit" as tenant "acme"
    And node 1 is killed
    Then the CLI verifies stream "acme/audit" against the saved digest as tenant "acme"
