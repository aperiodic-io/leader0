@recovery @core
Feature: A node says how far its recovery is, and a kill while it recovers costs the next start nothing
  A node that starts loads its snapshot and replays its log past it before it serves. On a
  large log that takes a while (the phases and the kill are `storage.feature`'s: a cell's
  recovery from its snapshot). Meanwhile its metrics port answers, so a liveness probe can tell a node
  that recovers from one that is dead and a readiness probe keeps traffic from it; and a node
  killed at any point of a start finds its checkpoint again at the next.

  Scenario: A recovering node answers its probes as alive and not yet serving, then as serving
    Given a 1-node cluster with 1 MiB segments
    When 4 writers each append 1500 batches of 2000 bytes with 1 copies
    And node 0 is killed and started while its probes are watched
    Then node 0's probes said it was alive and recovering, then that it was serving
    And every acknowledged batch is readable from node 0
