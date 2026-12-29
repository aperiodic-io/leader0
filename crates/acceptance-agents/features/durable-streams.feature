@durable @http
Feature: A client of the Durable Streams protocol reads and writes through the gateway
  The service's gateway serves the Durable Streams protocol (PROTOCOL.md, "DRAFT v1.0") at
  `/v1/stream/{name}`, the name under the tenant's prefix. Each stream is an owned stream whose
  owner the gateway holds, so a client's appends are acknowledged once they are on the
  node's disk, and an offset is the event's sequence number. A producer's batch is
  stored once however often it is sent, and a live reader (a long poll, or server-sent events)
  is told of each append as it is stored.

  Scenario: A stream created, appended to and read through the node killed twice
    Given a 1-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme" creates durable stream "chat" with content type "text/plain"
    And tenant "acme" appends "hello" to durable stream "chat"
    And node 0 is killed and restarted
    And tenant "acme" appends " world" to durable stream "chat"
    Then tenant "acme" reads "hello world" from durable stream "chat"
    When node 0 is killed and restarted
    And tenant "acme" appends "!" to durable stream "chat"
    Then tenant "acme" reads "hello world!" from durable stream "chat"

  Scenario: A read from an offset inside a batch reads from there
    Given a 1-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme" creates durable stream "notes" with content type "text/plain" holding "first"
    And tenant "acme" appends " second" to durable stream "notes"
    Then tenant "acme" reads "first second" from durable stream "notes" at offset 1

  Scenario: A fork reads its source's messages, then its own, after the source is deleted and a node killed
    Given a 1-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme" creates durable stream "draft" with content type "text/plain"
    And tenant "acme" appends "v1" to durable stream "draft"
    And tenant "acme" forks durable stream "draft" to "branch"
    And tenant "acme" appends " in the source" to durable stream "draft"
    And tenant "acme" appends " in the fork" to durable stream "branch"
    And tenant "acme" deletes durable stream "draft"
    And node 0 is killed and restarted
    Then tenant "acme" reads "v1 in the fork" from durable stream "branch"

  Scenario: A producer's retry through a restarted gateway is stored once
    Given a 1-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme" creates durable stream "jobs" with content type "text/plain"
    Then producer "p" of tenant "acme" sending batch 0 of epoch 0, "a", to durable stream "jobs" is answered 200
    And producer "p" of tenant "acme" sending batch 1 of epoch 0, "b", to durable stream "jobs" is answered 200
    When the gateway is killed and restarted
    Then producer "p" of tenant "acme" sending batch 1 of epoch 0, "b", to durable stream "jobs" is answered 204
    And producer "p" of tenant "acme" sending batch 2 of epoch 0, "c", to durable stream "jobs" is answered 200
    And tenant "acme" reads "abc" from durable stream "jobs"

  Scenario: A long poll at the tail is woken by an append
    Given a 1-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme" creates durable stream "live" with content type "text/plain"
    And tenant "acme" long-polls durable stream "live" from its tail
    And tenant "acme" appends "news" to durable stream "live"
    Then the long poll is answered 200 with "news" within 10 seconds

  Scenario: An SSE reader resumes from its last offset after the gateway restarts
    Given a 1-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme" creates durable stream "feed" with content type "text/plain"
    And tenant "acme" appends "one" to durable stream "feed"
    And tenant "acme" follows durable stream "feed" over SSE from its start
    Then the SSE reader reads "one" within 10 seconds
    When the gateway is killed and restarted
    And tenant "acme" appends "two" to durable stream "feed"
    And the SSE reader follows durable stream "feed" again from the last offset it was given
    Then the SSE reader reads "two" within 10 seconds, and not "one" again

  Scenario: A stream within its TTL survives
    Given a 1-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme" creates durable stream "keep" with content type "text/plain" and TTL 4 seconds holding "a"
    And 2 seconds pass
    Then tenant "acme" reads "a" from durable stream "keep"

  Scenario: A stream idle past its TTL is deleted
    Given a 1-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme" creates durable stream "gone" with content type "text/plain" and TTL 1 second holding "a"
    And 2 seconds pass
    Then tenant "acme" reading durable stream "gone" is answered 404

  Scenario: Reads keep a stream alive past its TTL from its last write, across the gateway's restart
    Given a 1-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme" creates durable stream "read" with content type "text/plain" and TTL 3 seconds holding "a"
    And tenant "acme" reads "a" from durable stream "read" each second for 5 seconds
    And the gateway is killed and restarted
    Then tenant "acme" reads "a" from durable stream "read"

  Scenario: A stream written through a second gateway is forked whole through the first
    Given a 1-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    And a second gateway of the same config
    When tenant "acme" creates durable stream "plan" with content type "text/plain"
    And tenant "acme" appends "a" to durable stream "plan"
    And tenant "acme" appends "b" to durable stream "plan" through the second gateway
    And tenant "acme" forks durable stream "plan" to "variant"
    Then tenant "acme" reads "ab" from durable stream "variant"

  Scenario: A stream written through a second gateway is not read stale through the first
    Given a 1-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    And a second gateway of the same config
    When tenant "acme" creates durable stream "shared" with content type "text/plain"
    And tenant "acme" appends "a" to durable stream "shared"
    Then tenant "acme" reads "a" from durable stream "shared", up to date
    When tenant "acme" appends "b" to durable stream "shared" through the second gateway
    Then tenant "acme" reads "ab" from durable stream "shared", up to date
    When tenant "acme" appends "c" to durable stream "shared" through the second gateway
    Then tenant "acme" reads "abc" from durable stream "shared", up to date
    And tenant "acme" reads "abc" from durable stream "shared", up to date through the second gateway

  Scenario: Of two clients that read the same end, the first to append wins and the other is told where the stream ends
    Given a 1-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme" creates durable stream "thread" with content type "text/plain"
    And client "a" of tenant "acme" reads the end of durable stream "thread"
    And client "b" of tenant "acme" reads the end of durable stream "thread"
    Then client "a" appending "A1" to durable stream "thread" at the end it read is answered 204
    And client "b" appending "B1" to durable stream "thread" at the end it read is answered 409, with the end after "A1"
    And tenant "acme" reads "A1" from durable stream "thread"
    When client "b" of tenant "acme" reads the end of durable stream "thread"
    Then client "b" appending "B1" to durable stream "thread" at the end it read is answered 204
    And tenant "acme" reads "A1B1" from durable stream "thread"

  Scenario: A writer that read a stream deleted and created again since is refused as the producer it read, though the new one ends where it read the old one to end
    The new stream's offsets start again, so the end alone does not tell it from the old one: the
    producer of the old one's last batch does, as the new one does not know it. The LangGraph
    checkpoint savers append so (docs/LANGGRAPH.md).
    Given a 1-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme" creates durable stream "turns" with content type "text/plain"
    Then producer "p" of tenant "acme" sending batch 0 of epoch 0, "a", to durable stream "turns" is answered 200
    When client "a" of tenant "acme" reads the end of durable stream "turns"
    And tenant "acme" deletes durable stream "turns"
    And tenant "acme" creates durable stream "turns" with content type "text/plain"
    Then producer "q" of tenant "acme" sending batch 0 of epoch 0, "b", to durable stream "turns" is answered 200
    And client "a" appending "c" to durable stream "turns" at the end it read, as batch 1 of producer "p", is answered 400
    And tenant "acme" reads "b" from durable stream "turns"
    And client "a" appending "c" to durable stream "turns" at the end it read is answered 204
    And tenant "acme" reads "bc" from durable stream "turns"

  Scenario: Messages are read by their number, and the last few
    Given a 1-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme" creates durable stream "chunks" with content type "text/plain"
    And tenant "acme" appends "a" to durable stream "chunks"
    And tenant "acme" appends "b" to durable stream "chunks"
    And tenant "acme" appends "c" to durable stream "chunks"
    Then tenant "acme" reads "bc" from message 1 of durable stream "chunks"
    And tenant "acme" reads "c", which is message 2, as the last 1 messages of durable stream "chunks"
    And durable stream "chunks" of tenant "acme" holds 3 messages

  Scenario: A long stream is taken over from its checkpoint, and its first batch is still known
    Given a 1-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme" creates durable stream "long" with content type "text/plain"
    And producer "p" of tenant "acme" appends 24 batches of 64 KiB to durable stream "long"
    And the gateway is killed and restarted
    Then durable stream "long" of tenant "acme" holds 24 messages
    And producer "p" of tenant "acme" sending its 64 KiB batch 0 to durable stream "long" is answered 204
    And producer "p" of tenant "acme" sending its 64 KiB batch 23 to durable stream "long" is answered 204
    And producer "p" of tenant "acme" sending its 64 KiB batch 24 to durable stream "long" is answered 200
    And tenant "acme" reads batches 3 on from message 3 of durable stream "long"

  Scenario: A stream trimmed by retention is served from what is kept, and says that the rest is gone
    Given a 1-node cluster with 1 MiB segments and 4 MiB retention
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When tenant "acme" creates durable stream "old" with content type "text/plain"
    And producer "p" of tenant "acme" appends 120 batches of 64 KiB to durable stream "old"
    And retention has run on node 0
    And the gateway is killed and restarted
    Then durable stream "old" of tenant "acme" holds 120 messages
    And tenant "acme" reading message 0 of durable stream "old" is answered 410
    And tenant "acme" reads batches 119 on from message 119 of durable stream "old"
    And producer "p" of tenant "acme" sending its 64 KiB batch 120 to durable stream "old" is answered 200
