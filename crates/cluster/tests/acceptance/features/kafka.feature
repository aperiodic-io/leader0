@kafka @core
Feature: Kafka clients read and write through the experimental Kafka listener
  The listener (`leader0-kafka`, docs/KAFKA-COMPATIBILITY.md) is a process of its own beside the
  nodes, off unless an operator runs it. Its clients sign in over SASL/PLAIN with the token its
  config gives as their password, create topics, produce and fetch records. Each topic partition
  is an owned stream under the config's prefix (`{prefix}kafka/{topic}/{partition}`), so the
  offsets are dense and a write is acknowledged once a majority of the stream's nodes holds it.
  The client here is rskafka, a Kafka client library, and raw Kafka frames for what it cannot send.
  (From darkfiber#954, by almostintuitive: its gateway door's scenarios, against Core's binaries.)

  Scenario: Records come back byte for byte, keys and headers included, after the listener's restart
    Given a 3-node cluster with 1 MiB segments
    And a Kafka listener where tenant "acme" holds a token for "acme/"
    When a Kafka client for tenant "acme" creates topic "orders" with 2 partitions
    And the Kafka client for tenant "acme" produces the sample records to "orders" partition 1 with no compression
    And the Kafka listener is killed and restarted
    Then the Kafka client for tenant "acme" reads the sample records back from "orders" partition 1 byte for byte

  Scenario Outline: A <codec> batch is stored, and a damaged one is refused and stores nothing
    Given a 3-node cluster with 1 MiB segments
    And a Kafka listener where tenant "acme" holds a token for "acme/"
    When a Kafka client for tenant "acme" creates topic "zipped" with 1 partitions
    And the Kafka client for tenant "acme" produces the sample records to "zipped" partition 0 with <codec> compression
    Then the Kafka client for tenant "acme" reads the sample records back from "zipped" partition 0 byte for byte
    And a damaged <codec> batch from tenant "acme" to "zipped" partition 0 is refused as corrupt
    And "zipped" partition 0 of tenant "acme" ends at the sample records

    Examples:
      | codec  |
      | gzip   |
      | snappy |
      | lz4    |
      | zstd   |

  Scenario: Records produced while a node is down are all read back
    Given a 3-node cluster with 1 MiB segments
    And a Kafka listener where tenant "acme" holds a token for "acme/"
    When a Kafka client for tenant "acme" creates topic "orders" with 1 partitions
    And node 2 is stopped
    And the Kafka client for tenant "acme" produces the sample records to "orders" partition 0 with no compression
    And node 2 is started
    Then the Kafka client for tenant "acme" reads the sample records back from "orders" partition 0 byte for byte

  Scenario: With its topics' class owned, a topic is created and produced to while a node is down
    A partition is an owned stream. Of an owned class, a stream no owner has held is claimed by
    a majority, so a topic is created, and taken records, with one of three nodes down.
    Given a 3-node cluster with 1 MiB segments
    And a Kafka listener where tenant "acme" holds a token for "acme/"
    When the operator gives every node the list of all 3 nodes, where the streams "acme/kafka/*" are owned
    And node 2 is stopped
    And a Kafka client for tenant "acme" creates topic "orders" with 1 partitions
    And the Kafka client for tenant "acme" produces the sample records to "orders" partition 0 with no compression
    And node 2 is started
    Then the Kafka client for tenant "acme" reads the sample records back from "orders" partition 0 byte for byte

  Scenario: Records and committed offsets survive a node's stop and the listener's restart
    Given a 3-node cluster with 1 MiB segments
    And a Kafka listener where tenant "acme" holds a token for "acme/"
    When a Kafka client for tenant "acme" creates topic "orders" with 2 partitions
    And the Kafka client for tenant "acme" produces the sample records to "orders" partition 1 with no compression
    And the Kafka client for tenant "acme" commits offset 3 for group "billing" on "orders" partition 1
    When node 1 is stopped
    And the Kafka listener is killed and restarted
    Then the Kafka client for tenant "acme" reads the sample records back from "orders" partition 1 byte for byte
    And the Kafka client for tenant "acme" sees committed offset 3 for group "billing" on "orders" partition 1

  Scenario: A client without valid credentials is served nothing but ApiVersions and SASL
    Given a 3-node cluster with 1 MiB segments
    And a Kafka listener where tenant "acme" holds a token for "acme/"
    Then an unauthenticated Kafka client is answered ApiVersions and refused Metadata by the Kafka listener
    And a Kafka client with a wrong token is refused SASL/PLAIN authentication
    And a Kafka client library with a wrong token cannot connect
    And the Kafka listener's log says "kafka: unauthenticated"

  Scenario: A listener's clients see and reach only its prefix's topics
    Given a 3-node cluster with 1 MiB segments
    And a Kafka listener where tenant "acme" holds a token for "acme/"
    And a Kafka listener where tenant "bolt" holds a token for "bolt/"
    When a Kafka client for tenant "acme" creates topic "orders" with 1 partitions
    And the Kafka client for tenant "acme" produces the sample records to "orders" partition 0 with no compression
    Then the Kafka client for tenant "bolt" does not see topic "orders"
    And the Kafka client for tenant "bolt" is told "orders" partition 0 does not exist
    When a Kafka client for tenant "bolt" creates topic "orders" with 1 partitions
    Then "orders" partition 0 of tenant "bolt" holds 0 records
    And "orders" partition 0 of tenant "acme" ends at the sample records

  Scenario: A request over the listener's limit is refused, stores nothing, and the listener goes on
    Given a 3-node cluster with 1 MiB segments
    And a Kafka listener where tenant "acme" holds a token for "acme/"
    When a Kafka client for tenant "acme" creates topic "big" with 1 partitions
    Then a Kafka request of 101 MiB from tenant "acme" is refused and its connection closed
    And the Kafka listener's log says "over the listener's limit"
    And a record of 5 MiB from tenant "acme" to "big" partition 0 is refused as too large
    And "big" partition 0 of tenant "acme" holds 0 records
    When the Kafka client for tenant "acme" produces the sample records to "big" partition 0 with no compression
    Then the Kafka client for tenant "acme" reads the sample records back from "big" partition 0 byte for byte

  Scenario: A produce of several partitions over 8 MiB is stored, a request only past 100 MiB is closed
    Given a 3-node cluster with 8 MiB segments
    And a Kafka listener where tenant "acme" holds a token for "acme/"
    When a Kafka client for tenant "acme" creates topic "big" with 3 partitions
    And a Kafka client for tenant "acme" produces one record of 3 MiB to each of the 3 partitions of "big" in one request
    Then "big" partition 0 of tenant "acme" holds 1 records of 3 MiB
    And "big" partition 1 of tenant "acme" holds 1 records of 3 MiB
    And "big" partition 2 of tenant "acme" holds 1 records of 3 MiB

  Scenario: A consumer reads a backlog of more than 8 MiB, asking for 16 MiB a partition
    Given a 3-node cluster with 8 MiB segments
    And a Kafka listener where tenant "acme" holds a token for "acme/"
    When a Kafka client for tenant "acme" creates topic "big" with 1 partitions
    And a Kafka client for tenant "acme" produces 4 records of 3 MiB to "big" partition 0
    Then "big" partition 0 of tenant "acme" holds 4 records of 3 MiB

  Scenario: Transactions and unallocated producer IDs are refused, and nothing is stored
    Given a 3-node cluster with 1 MiB segments
    And a Kafka listener where tenant "acme" holds a token for "acme/"
    When a Kafka client for tenant "acme" creates topic "orders" with 1 partitions
    Then a Kafka client for tenant "acme" asking for a transactional producer id is refused with error 35
    And a transactional produce from tenant "acme" to "orders" partition 0 is refused with error 35
    And an idempotent batch from tenant "acme" to "orders" partition 0 is refused with error 59
    And "orders" partition 0 of tenant "acme" holds 0 records

  Scenario: An operator reads the listener's traffic in its /metrics
    Given a 3-node cluster with 1 MiB segments
    And a Kafka listener where tenant "acme" holds a token for "acme/"
    When a Kafka client for tenant "acme" creates topic "orders" with 1 partitions
    And the Kafka client for tenant "acme" produces the sample records to "orders" partition 0 with no compression
    And a Kafka client with a wrong token is refused SASL/PLAIN authentication
    Then the Kafka listener's /metrics counts at least 1 of leader0_kafka_requests_total{kind="produce"}
    And the Kafka listener's /metrics counts at least 1 of leader0_kafka_errors_total{kind="sasl_authenticate",outcome="sasl_authentication_failed"}
    And the Kafka listener's /metrics counts at least 1 of leader0_kafka_received_bytes_total
    And the Kafka listener's /metrics counts at least 1 of leader0_kafka_sent_bytes_total
    And the Kafka listener's /metrics counts at least 1 of leader0_kafka_connections_total

  Scenario: Topic durability settings cannot silently be ignored
    Given a 3-node cluster with 1 MiB segments
    And a Kafka listener where tenant "acme" holds a token for "acme/"
    Then Kafka refuses a topic requiring three in-sync replicas

  Scenario: Deleting a topic fails explicitly and leaves its records readable
    Given a 3-node cluster with 1 MiB segments
    And a Kafka listener where tenant "acme" holds a token for "acme/"
    When a Kafka client for tenant "acme" creates topic "orders" with 1 partitions
    And the Kafka client for tenant "acme" produces the sample records to "orders" partition 0 with no compression
    Then Kafka refuses deletion of orders
    And the Kafka client for tenant "acme" reads the sample records back from "orders" partition 0 byte for byte

  Scenario: A reader resumes after the partition's coordinator restarts with the listener still up
    Given a 3-node cluster with 1 MiB segments
    And a Kafka listener where tenant "acme" holds a token for "acme/"
    When a Kafka client for tenant "acme" creates topic "orders" with 1 partitions
    And the Kafka client for tenant "acme" produces the sample records to "orders" partition 0 with no compression
    And the coordinator of "acme/kafka/orders/0" restarts
    Then the Kafka client for tenant "acme" reads the sample records back from "orders" partition 0 byte for byte

  Scenario: A malformed multi-partition produce cannot leave a partial write
    Given a 3-node cluster with 1 MiB segments
    And a Kafka listener where tenant "acme" holds a token for "acme/"
    When a Kafka client for tenant "acme" creates topic "orders" with 2 partitions
    And the second partition of a Kafka produce request is truncated
    Then "orders" partition 0 of tenant "acme" holds 0 records

  Scenario: The listener refuses a Kafka frame larger than its request budget
    Given a 3-node cluster with 1 MiB segments
    And a Kafka listener with a 4096 byte request budget
    Then the Kafka listener closes a connection declaring 4097 bytes before the body arrives

  Scenario: An idempotent retry after the listener's restart keeps its offset, and conflicting retries and gaps are refused
    Given a 3-node cluster with 1 MiB segments
    And a Kafka listener where tenant "acme" holds a token for "acme/"
    When a Kafka client for tenant "acme" creates topic "orders" with 1 partitions
    And an idempotent producer writes to orders
    And the Kafka listener is killed and restarted
    Then the producer can retry and continue without duplicates or sequence gaps

  Scenario: Produce requests sent without waiting for an answer are answered in order, and sent again after a restart are stored once
    Given a 3-node cluster with 1 MiB segments
    And a Kafka listener where tenant "acme" holds a token for "acme/"
    When a Kafka client for tenant "acme" creates topic "orders" with 1 partitions
    And an idempotent producer sends 5 Produce requests of 2 records to "orders" without waiting for an answer
    Then the 5 answers come in the order sent, each stored after the one before
    When the Kafka listener is killed and restarted
    And the same 5 Produce requests are sent again without waiting for an answer
    Then the 5 answers come in the order sent, each where it was stored
    And "orders" partition 0 of tenant "acme" holds 10 records of 1000 bytes

  Scenario: A classic group fences an expired member and recovers its committed position on restart
    Given a 3-node cluster with 1 MiB segments
    And a Kafka listener where tenant "acme" holds a token for "acme/"
    When a Kafka client for tenant "acme" creates topic "orders" with 1 partitions
    And a Kafka group member commits offset 3 and its session expires
    And the Kafka listener is killed and restarted
    Then the Kafka client for tenant "acme" sees committed offset 3 for group "billing" on "orders" partition 0

  Scenario: A standalone consumer recovers its checkpoint metadata and leader epoch after restart
    Given a 3-node cluster with 1 MiB segments
    And a Kafka listener where tenant "acme" holds a token for "acme/"
    When a Kafka client for tenant "acme" creates topic "orders" with 1 partitions
    And a Kafka consumer commits a checkpoint with metadata and a leader epoch
    And the Kafka listener is killed and restarted
    Then the Kafka consumer recovers the checkpoint metadata and leader epoch
