@storage
Feature: A node refuses new writes before its disk fills, and takes them again once there is room
  The write gate (docs/ARCHITECTURE.md, "The write gate"): while the data directory's volume has
  less free than `disk_reserve_bytes` (two segments unless the config says), the node refuses
  clients' appends with the answer a client retries, before anything of them is stored, rather
  than write until the disk is full, which is fatal (diskfull.feature). Retention and deletes
  still run, and free the room that reopens it: here a delete, whose rewrite copies forward what
  the other streams keep in the segments it drops. (The disk here is the shim of `lostwrites.c`
  with a size: the volume is that many bytes, of which the data directory holds what its files
  take, and a write that would grow a file past it fails with ENOSPC.)

  @node
  Scenario: A volume that says no size leaves the write gate open for its disk, and the node says so
    A filesystem with no statfs (some FUSE ones) reports a volume of 0 bytes. Taken as a full
    disk it closed the gate for good, and the node took no append again (found by the Jepsen
    suite on LazyFS): a volume of no size is not known, the disk's half of the gate stays open,
    and the node says so in its metrics.
    Given a filesystem that can fill up
    And a 1-node cluster with 1 MiB segments
    And node 0's volume reports no size
    When a writer appends 10 batches of 4000 bytes with 1 copy
    Then node 0's metrics say its write gate does not know its disk, and the gate is open
