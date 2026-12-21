@archive
Feature: Each stream is archived off-site once, to its tenant's destination, and an empty cluster is restored from the archive
  An operator gives the nodes an object store at another site, and may give a tenant one
  of its own. One of a stream's nodes archives it there within seconds of an
  acknowledgement, without an append ever waiting for the store, and another takes over
  when that node is gone: the store holds each batch once, not once a node, and a
  tenant's batches only where its record says. The nodes say in their metrics how far
  behind they are, by destination. After the cluster is lost, the operator restores an
  empty one from the store alone, all of it or one tenant: every archived batch under its
  identity, the tenants and their keys, and nothing of a deleted stream. An archive with
  an object missing or damaged is refused, not restored short.

  @core
  @cluster
  Scenario: Everything acknowledged reaches the archive once, through a node killed and a store that is away
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    When a writer appends 300 batches of 4000 bytes with 3 copies
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    And the archive holds every acknowledged batch once: its bytes are the batches', not one copy a node
    When a writer appends 300 batches of 4000 bytes with 2 copies while node 1 is killed 3 times
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    When the archive's store is unreachable
    And a writer appends 200 batches of 4000 bytes to stream "plain/1" with 3 copies
    Then within 15 seconds every node's metrics count failed passes of the archive, and how far it is behind
    And a cursor reads every batch of stream "plain/1" from every node
    When node 2 is killed and restarted
    And the archive's store is back
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    And every acknowledged batch is held by all 3 nodes

  @core
  @cluster
  Scenario: The node that archives a stream is killed, and another takes over within the bound
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    When a writer appends 200 batches of 4000 bytes with 2 copies
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    When the node that archives the writer's stream is killed
    And the writer appends 200 more batches
    Then within 20 seconds another node has taken over, and the archive holds every acknowledged batch

  @core
  @cluster
  Scenario: The node that archives a stream is killed as it archives new batches, its pack being put or just landed: another takes over, and the archive holds every acknowledged batch once
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    When a writer appends 200 batches of 4000 bytes with 2 copies
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    When the writer appends 1000 more batches, and the node that archives its stream is killed as it archives them
    Then within 30 seconds another node has taken over, and the archive holds every acknowledged batch
    And the archive holds every acknowledged batch once: its bytes are the batches', not one copy a node

  @core
  @cluster
  Scenario: The node that archives a stream is frozen past the bound: another takes over, and the frozen one, run again, puts nothing twice
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    When a writer appends 200 batches of 4000 bytes with 2 copies
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    When the node that archives the writer's stream is frozen
    And the writer appends 200 more batches
    Then within 40 seconds the archive holds every acknowledged batch
    When the frozen nodes run again
    And 5 seconds pass
    Then the archive holds every acknowledged batch once: its bytes are the batches', not one copy a node

  @core
  @cluster
  Scenario Outline: A restore refuses an archive with a chunk <how>, and says which sequences it cannot read
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    When a writer appends 50 batches of 4000 bytes with 3 copies
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    When the writer appends 50 more batches
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    When the writer appends 50 more batches
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    When a chunk in the archive is <how>
    Then a restore of an empty node fails and names the sequences it cannot read, and restores the rest only when told to go on

    Examples:
      | how     |
      | damaged |
      | missing |

  @core
  @cluster
  Scenario: What retention drops while the store is away is counted, and no append waits for the store
    Given a 3-node cluster with 1 MiB segments and 4 MiB retention, archived every second to a directory
    When a writer appends 50 batches of 4000 bytes with 3 copies
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    When the archive's store is unreachable
    And the writer appends 3000 more batches
    And retention has run on every node
    And the archive's store is back
    Then within 60 seconds every node's metrics say the archive holds all it is to archive
    And the nodes' metrics count sequences the archive never held
    And the newest 100 batches are readable from node 0

  @object_store @core
  @cluster
  Scenario: A tiered stream leaves every node's disk past its age limit, and every node reads it whole from the store, the one that does not put it too
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    And the nodes keep stream "logs/app" 2 seconds and tier it
    When a writer appends 30 batches of 1000 bytes to stream "logs/app" with 3 copies
    Then within 30 seconds no node that is up holds any of the first 30 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node

  @object_store @core
  @cluster
  Scenario: The node that puts a tiered stream is killed: another takes over, goes on putting it, and every node still reads it whole
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    And the nodes keep stream "logs/app" 2 seconds and tier it
    When a writer appends 30 batches of 1000 bytes to stream "logs/app" with 2 copies
    Then within 30 seconds no node that is up holds any of the first 30 batches of stream "logs/app" on its disk
    When the node that archives the writer's stream is killed
    And the writer appends 30 more batches
    Then within 30 seconds no node that is up holds any of the first 60 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node

  @core
  @cluster
  Scenario: A node restarted behind its peers takes what they put, and puts no pack of its own
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    When a writer appends 50 batches of 4000 bytes with 2 copies
    Then within 30 seconds the archive holds every acknowledged batch
    When node 2 is stopped
    And the writer appends 50 more batches
    Then within 30 seconds the archive holds every acknowledged batch
    When node 0 is stopped
    And node 1 is stopped
    And node 2 is started
    Then within 30 seconds node 2 has looked at what the archive holds and archives its streams, having put no pack
