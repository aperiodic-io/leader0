@cluster @durable @http
Feature: A client of the Durable Streams protocol reads and writes through the gateway
  The service's gateway serves the Durable Streams protocol (PROTOCOL.md, "DRAFT v1.0") at
  `/v1/stream/{name}`, the name under the tenant's prefix. Each stream is an owned stream whose
  owner the gateway holds, so a client's appends are acknowledged once a majority of the
  stream's nodes hold them, and an offset is the event's sequence number. A producer's batch is
  stored once however often it is sent, and a live reader (a long poll, or server-sent events)
  is told of each append as it is stored.

  Scenario: A stream created, appended to and read through a node killed
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme" creates durable stream "chat" with content type "text/plain"
    And tenant "acme" appends "hello" to durable stream "chat"
    And node 1 is stopped
    And tenant "acme" appends " world" to durable stream "chat"
    Then tenant "acme" reads "hello world" from durable stream "chat"
    When node 1 is started
    And node 0 is killed and restarted
    And tenant "acme" appends "!" to durable stream "chat"
    Then tenant "acme" reads "hello world!" from durable stream "chat"

  Scenario: A fork reads its source's messages, then its own, after the source is deleted and a node killed
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme" creates durable stream "draft" with content type "text/plain"
    And tenant "acme" appends "v1" to durable stream "draft"
    And tenant "acme" forks durable stream "draft" to "branch"
    And tenant "acme" appends " in the source" to durable stream "draft"
    And tenant "acme" appends " in the fork" to durable stream "branch"
    And tenant "acme" deletes durable stream "draft"
    And node 0 is killed and restarted
    Then tenant "acme" reads "v1 in the fork" from durable stream "branch"

  Scenario: A stream written through a second gateway is forked whole through the first
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    And a second gateway of the same config
    When tenant "acme" creates durable stream "plan" with content type "text/plain"
    And tenant "acme" appends "a" to durable stream "plan"
    And tenant "acme" appends "b" to durable stream "plan" through the second gateway
    And tenant "acme" forks durable stream "plan" to "variant"
    Then tenant "acme" reads "ab" from durable stream "variant"

  Scenario: A stream written through a second gateway is not read stale through the first
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    And a second gateway of the same config
    When tenant "acme" creates durable stream "shared" with content type "text/plain"
    And tenant "acme" appends "a" to durable stream "shared"
    Then tenant "acme" reads "a" from durable stream "shared", up to date
    When node 1 is stopped
    And tenant "acme" appends "b" to durable stream "shared" through the second gateway
    Then tenant "acme" reads "ab" from durable stream "shared", up to date
    When tenant "acme" appends "c" to durable stream "shared" through the second gateway
    Then tenant "acme" reads "abc" from durable stream "shared", up to date
    And tenant "acme" reads "abc" from durable stream "shared", up to date through the second gateway

  Scenario: A gateway killed with a batch in flight: sent again through another gateway, the batch is stored once
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    And a second gateway of the same config
    When tenant "acme" creates durable stream "run" with content type "text/plain"
    And client "a" of tenant "acme" reads the end of durable stream "run"
    And client "a" sends "step 1;" to durable stream "run" at the end it read, and the gateway is killed before it hears
    And clients go to the second gateway
    Then client "a" sending it again to durable stream "run" is answered as stored
    And tenant "acme" reads "step 1;" from durable stream "run"

  Scenario: Two runners through two gateways, a node down: one appends, the other is refused
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    And a second gateway of the same config
    When tenant "acme" creates durable stream "turn" with content type "text/plain"
    And client "a" of tenant "acme" reads the end of durable stream "turn"
    And clients go to the second gateway
    And client "b" of tenant "acme" reads the end of durable stream "turn"
    And node 1 is stopped
    Then client "b" appending "B1" to durable stream "turn" at the end it read is answered 204
    When clients go to the first gateway
    Then client "a" appending "A1" to durable stream "turn" at the end it read is answered 409, with the end after "B1"
    And tenant "acme" reads "B1" from durable stream "turn"
