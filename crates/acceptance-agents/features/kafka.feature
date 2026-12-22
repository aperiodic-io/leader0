@kafka
Feature: Kafka clients reach their tenant's topics through the gateway
  The gateway's Kafka door is off unless the operator gives it `listen_kafka`. A Kafka client
  signs in over SASL/PLAIN with a tenant's token as its password. Each topic partition is an
  owned stream under the tenant's first prefix (`{prefix}kafka/{topic}/{partition}`), which the
  gateway's other doors serve as any stream. (The listener is leader0-kafka's, the node's own.)

  Scenario: A tenant sees and reaches only the topics under its own prefix, across the node killed and restarted
    Given a 1-node cluster with 1 MiB segments
    And the service's gateway is to have a Kafka door
    And the service's gateway where tenants "acme" and "bolt" hold tokens for "acme/" and "bolt/"
    When a Kafka client as tenant "acme" creates topic "orders" with 1 partitions at the gateway
    And a Kafka client as tenant "acme" produces 5 records to "orders" partition 0 at the gateway
    Then a Kafka client as tenant "bolt" does not see topic "orders" at the gateway
    When a Kafka client as tenant "bolt" creates topic "orders" with 1 partitions at the gateway
    And node 0 is killed and restarted
    Then a Kafka client as tenant "bolt" reads 0 records from "orders" partition 0 at the gateway
    And a Kafka client as tenant "acme" reads 5 records from "orders" partition 0 at the gateway
    And a client with no SDK reads 5 events from stream "acme/kafka/orders/0" as tenant "acme"
    And a Kafka connection as tenant "nobody" is refused at the gateway's sign-in
