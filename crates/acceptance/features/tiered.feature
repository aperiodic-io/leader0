@tiered
Feature: A cell's tiered streams are kept in its archive past their age on the disks, and read from there
  An operator gives the nodes an object store (`object_store`) and marks a class of streams to stay
  there past the disks' age (`tier: true`), for a time or for good (`remote_retention_ms`). The leader
  puts a tiered stream's batches in packs of its own as it archives the log, and the log says where
  each is; once the disks let them go, a cursor reads them from the archive, byte for byte, on any
  node. Nothing leaves a disk before the archive has it, a delete needs no store, and what the
  archive no longer keeps goes from it a pack at a time. (issue #497, T; the model is
  `CellTier`. These were `object_store.feature`'s on the old engine.)

  @core
  Scenario: A tiered stream read or tailed from the start after its age on the disk is served whole from the archive, and listed
    Given a 1-node cluster with 1 MiB segments, archived every second to a directory
    And the nodes keep their streams 2 seconds, and tier those of "logs/*"
    When a writer appends 30 batches of 1000 bytes to stream "logs/app" with 1 copy
    Then within 30 seconds no node that is up holds any of the first 30 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node
    And a tail of stream "logs/app" from its start on node 0 receives every batch, in order
    And a list of the streams under "logs" through node 0 names "logs/app" or is refused
    And the archive holds stream "logs/app" in packs of its own

  @core
  Scenario: A tiered stream's writer goes on past the age on the disk while what is past it leaves the disk, through kills, and a cursor reads it all back
    Given a 1-node cluster with 1 MiB segments, archived every second to a directory
    And the nodes keep their streams 2 seconds, and tier those of "logs/*"
    When a writer appends 30 batches of 1000 bytes to stream "logs/app" with 1 copy
    And node 0 is killed and restarted
    Then within 30 seconds no node that is up holds any of the first 30 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node
    When 3 seconds pass
    And the writer appends 30 more batches
    And node 0 is killed and restarted
    Then within 30 seconds no node that is up holds any of the first 60 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node

  @core
  Scenario: A tiered stream reads whole from the archive across a kill, and from a cell restored empty from it
    Given a 1-node cluster with 1 MiB segments, archived every second to a directory
    And the nodes keep their streams 2 seconds, and tier those of "logs/*"
    When a writer appends 30 batches of 1000 bytes to stream "other" with 1 copy
    And a writer appends 30 batches of 1000 bytes to stream "logs/app" with 1 copy
    Then within 30 seconds no node that is up holds any of the first 30 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node
    When node 0 is killed and restarted
    Then a cursor reads every batch of stream "logs/app" from every node
    When the cell is lost, and restored empty from the archive
    Then a cursor reads every batch of stream "logs/app" from every node
    And a cursor reads every batch of stream "other" from every node

  @core
  Scenario: A tiered stream whose writer went on in a new epoch once its first left the disk restores whole, each epoch
    Given a 1-node cluster with 1 MiB segments, archived every second to a directory
    And the nodes keep their streams 2 seconds, and tier those of "logs/*"
    When a writer appends 30 batches of 1000 bytes to stream "logs/app" with 1 copy
    Then within 30 seconds no node that is up holds any of the first 30 batches of stream "logs/app" on its disk
    When the writer of stream "logs/app" goes on in a new epoch with 10 more batches
    Then within 30 seconds every node's metrics say the archive holds all it is to archive
    And a cursor reads every batch of each epoch of stream "logs/app" from every node
    When the cell is lost, and restored empty from the archive
    Then a cursor reads every batch of each epoch of stream "logs/app" from every node

  # (the old engine let a mirrored stream go by its age while the store was away: on a cell nothing
  # leaves the log before the archive has it, a tiered stream or not, archive.feature's promise)
  @core
  Scenario: With the store unreachable a tiered stream stays on the node, and leaves it once the store is back
    Given a 1-node cluster with 1 MiB segments, archived every second to a directory
    And the nodes keep their streams 2 seconds, and tier those of "logs/*"
    When the archive's store is unreachable
    And a writer appends 30 batches of 1000 bytes to stream "logs/app" with 1 copy
    And 4 seconds pass
    Then node 0 still holds the first 30 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node
    When the archive's store is back
    Then within 30 seconds no node that is up holds any of the first 30 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node

  @core
  Scenario: Restarted with the store unreachable, a node reads a tiered stream it holds from its disk
    Given a 1-node cluster with 1 MiB segments, archived every second to a directory
    And the nodes keep their streams 2 seconds, and tier those of "logs/*"
    When the archive's store is unreachable
    And a writer appends 30 batches of 1000 bytes to stream "logs/app" with 1 copy
    And node 0 is killed and restarted
    Then node 0 still holds the first 30 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node

  # (the old engine refused it, to be tried again, for a node replaced empty knew nothing of a log the
  # store held; a cell's log has every batch's place, and the delete is an op of it: `CellTier`)
  @core
  Scenario: With the store unreachable a tiered stream's delete goes through, and its packs leave the archive once the store is back
    Given a 1-node cluster with 1 MiB segments, archived every second to a directory
    And the nodes keep their streams 2 seconds, and tier those of "logs/*"
    When a writer appends 30 batches of 1000 bytes to stream "logs/gone" with 1 copy
    And a writer appends 30 batches of 1000 bytes to stream "logs/app" with 1 copy
    Then within 30 seconds no node that is up holds any of the first 30 batches of stream "logs/gone" on its disk
    When the archive's store is unreachable
    And stream "logs/gone" is deleted through node 0
    Then a cursor reads no batch of stream "logs/gone" from node 0
    When the archive's store is back
    Then within 30 seconds the archive holds no pack of stream "logs/gone"
    And a cursor reads every batch of stream "logs/app" from every node

  @core
  Scenario: A tiered stream kept in the archive for a time loses its oldest batches there, and a read says where it begins
    Given a 1-node cluster with 1 MiB segments, archived every second to a directory
    And the nodes keep their streams 2 seconds, and tier those of "logs/*", the archive keeping them 6 seconds
    When a writer appends 30 batches of 1000 bytes to stream "logs/app" with 1 copy
    Then within 30 seconds no node that is up holds any of the first 30 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node
    When 4 seconds pass
    And the writer appends 30 more batches
    Then within 20 seconds a cursor from the start reads stream "logs/app" from node 0 beginning past its first batch, every batch from there on

  # (tiered.feature's of the old engine: every node reads it, a follower given the leader's snapshot too)
  @cluster
  Scenario: A tiered stream's writer goes on past the age on the disks, and every node reads it all back, one wiped and repaired too
    Given a 3-node cluster with 1 MiB segments, archived every second to a directory
    And the nodes keep their streams 3 seconds, and tier those of "logs/*"
    When a writer appends 30 batches of 1000 bytes to stream "logs/app" with 3 copies
    And 4 seconds pass
    And the writer appends 30 more batches
    Then within 30 seconds no node that is up holds any of the first 30 batches of stream "logs/app" on its disk
    And a cursor reads every batch of stream "logs/app" from every node
    When node 1 is stopped
    And node 1's data directory is wiped
    And node 1 is started
    And repair has run on every node
    Then within 30 seconds a cursor reads every batch of stream "logs/app" from every node
