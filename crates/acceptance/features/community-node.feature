# No job runs these: they are of a node built without the `enterprise` feature, so run them with
# LEADER0_NODE_BIN naming such a `leader0-node-single` (scripts/acceptance.py leaves `@community_build` out).
@community @community_build
Feature: The one-node Community binary refuses what it has not, and backs up and restores
  A Community node (`cargo build -p leader0-node --bin leader0-node-single`) runs alone: a
  config that asks for more copies, peers, the control plane, write caching or what an object
  store adds in a cluster (a tenant's own destination, the bound after which another node takes
  over its puts) is refused when the node starts, by the setting's name, saying that the cluster
  binary is `leader0-node` (Core), before the node writes anything, so the same directory still
  opens under it. A scoped token is Core's, one node's too. The operator backs a stopped node up to one file and restores it into an empty
  data directory (the design notes).

  Scenario Outline: A Community node refuses a config that needs a cluster, before it writes anything
    Given a 1-node cluster with 1 MiB segments
    When node 0 is stopped
    And node 0's config asks for <what>, with a data directory that does not exist yet
    Then node 0 refuses to start, saying "<setting>: this binary runs one node; for a cluster run leader0-node (Core)"
    And node 0's data directory does not exist

    Examples:
      | what                                        | setting                   |
      | 3 copies                                    | target_copies = 3         |
      | the control plane                           | control = true            |
      | an object store with a tenant's destination | object_store.destinations |
      | an object store with a takeover bound       | object_store.takeover_ms  |

  Scenario: A Community node answers a tenant's command by saying it needs the Enterprise edition
    Given a 1-node cluster with 1 MiB segments
    Then the operator creating tenant "acme" is told it needs the Enterprise edition

  Scenario: A Community node's command line sends a cluster to leader0-node and refuses a tenant's restore
    Given a 1-node cluster with 1 MiB segments
    Then the operator initialising 3 nodes is told this binary runs one node, and nothing is written
    And the operator restoring tenant "acme" to node 0 is told it needs the Enterprise edition

  Scenario: The operator backs up a stopped Community node, wipes it, and restores it: every acknowledged event and the saved positions come back
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 300 batches of 4000 bytes with 1 copy
    And reader group "ui" commits a position in the writer's stream at batch 200 through node 0
    Then the operator backing up node 0 while it runs is refused, saying "another node holds this data directory"
    When node 0 is stopped
    And the operator backs up node 0 to "node-0.backup"
    And node 0's data directory is wiped
    And the operator restores node 0 from "node-0.backup"
    And node 0 is started
    Then every acknowledged batch is readable from node 0
    And node 0 holds exactly the writer's acknowledged batches
    And reader group "ui"'s position in the writer's stream on node 0 is at batch 200

  Scenario: A restore killed in the middle leaves a node that refuses to start until the restore is run again, which finishes it
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 1 batches of 1000 bytes to stream "other" with 1 copy
    And node 0 is stopped
    And the operator backs up node 0 to "other.backup"
    And node 0 is started
    And a writer appends 2000 batches of 4000 bytes with 1 copy
    And node 0 is stopped
    And the operator backs up node 0 to "node-0.backup"
    And node 0's data directory is wiped
    And the operator's restore of node 0 from "node-0.backup" is killed after its first chunk
    Then node 0 refuses to start, saying "a restore of this directory did not finish"
    And the operator restoring node 0 from "other.backup" is refused, saying "another backup file"
    When the operator restores node 0 from "node-0.backup"
    And node 0 is started
    Then every acknowledged batch is readable from node 0
    And node 0 holds exactly the writer's acknowledged batches

  # (audit 2026-12-10: the marker named a file by its length, and a checksum the same for every
  # index, and this restore took both files' streams)
  Scenario: A restore killed in the middle and run again with another backup file of the same length is refused, and finishes with its own file's streams alone
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 1 batches of 100 bytes to stream "a1" with 1 copy
    And a writer appends 1 batches of 100 bytes to stream "a2" with 1 copy
    And a writer appends 1 batches of 100 bytes to stream "a3" with 1 copy
    And a writer appends 1 batches of 100 bytes to stream "a4" with 1 copy
    And node 0 is stopped
    And the operator backs up node 0 to "a.backup"
    And node 0's data directory is wiped
    And node 0 is started
    And a writer appends 1 batches of 100 bytes to stream "b1" with 1 copy
    And a writer appends 1 batches of 100 bytes to stream "b2" with 1 copy
    And a writer appends 1 batches of 100 bytes to stream "b3" with 1 copy
    And a writer appends 1 batches of 100 bytes to stream "b4" with 1 copy
    And node 0 is stopped
    And the operator backs up node 0 to "b.backup"
    Then the backup files "a.backup" and "b.backup" are of one length
    When node 0's data directory is wiped
    And the operator's restore of node 0 from "a.backup" is killed after its first chunk
    Then the operator restoring node 0 from "b.backup" is refused, saying "another backup file"
    When the operator restores node 0 from "a.backup"
    And node 0 is started
    Then node 0 holds exactly the streams "a1, a2, a3, a4"

  Scenario Outline: A backup file <how> is refused, and the node is left empty
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 300 batches of 4000 bytes with 1 copy
    And node 0 is stopped
    And the operator backs up node 0 to "node-0.backup"
    And node 0's data directory is wiped
    And the backup file "node-0.backup" <damage>
    Then the operator restoring node 0 from "node-0.backup" is refused, saying "<said>"
    And node 0's data directory does not exist

    Examples:
      | how                   | damage                                 | said              |
      | with one byte changed | has one byte of its last chunk changed | checksum mismatch |
      | cut short             | is cut short by 100 bytes              | cut short         |
