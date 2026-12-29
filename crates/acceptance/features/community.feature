# Run against a node built without the `enterprise` feature (ci.yml, acceptance-community):
# `@community_build` keeps them out of the shards, whose node is the Enterprise one.
@community @community_build
Feature: The Community edition is one node that keeps one copy
  A node of a cell of one runs alone: a config that asks for what a cell has not (more copies
  than it has nodes, a tenant's own object store, a takeover bound) is refused when the node
  starts, by the setting's name, before the node writes anything. A scoped token is taken, one
  node's too.

  Scenario Outline: A cell of one node refuses a config that asks for what it has not, before it writes anything
    Given a 1-node cluster with 1 MiB segments
    When node 0 is stopped
    And node 0's config asks for <what>, with a data directory that does not exist yet
    Then node 0 refuses to start, saying "<said>"
    And node 0's data directory does not exist

    Examples:
      | what                                        | said                      |
      | 3 copies                                    | target_copies 3 of 1      |
      | an object store with a tenant's destination | object_store.destinations |
      | an object store with a takeover bound       | object_store.takeover_ms  |
      | the mesh's replacement of nodes             | replace_after_ms          |
      | the mesh's replacement of voters            | replace_voters_after_ms   |
      | the mesh's lists through a log              | place_through_log         |
      | the mesh's number of voters                 | control_voters            |

  Scenario: A Community node takes no plain writer of a class its config makes owned, and an owner writes it
    A class of streams owned in the node's config takes no plain writer's batch, as a cluster's
    list makes it; an owner claims a stream of it and appends.
    Given a 1-node cluster with 1 MiB segments, where stream "session/*" is owned
    Then a new writer of stream "session/1" is refused by node 0
    When owner "first" takes stream "session/1" over
    And owner "first" appends 2 events to stream "session/1"
    Then owner "first" reads every acknowledged event of stream "session/1" at its number, 2 of them

  Scenario: The files init writes hold the cluster's token, and are the operator's alone
    Given a 1-node cluster with 1 MiB segments
    Then the files init writes are the operator's alone under a umask of 022, and again when it runs over them

  Scenario: A Community node acknowledges a write only once it is on disk, with one copy by default
    Given a filesystem that loses unsynced writes
    And a 1-node cluster with 1 MiB segments
    Then the config init wrote for node 0 asks for 1 copy
    When a writer appends 300 batches or more of 4000 bytes with 1 copy while node 0 loses power 3 times
    Then unsynced writes were lost
    And every acknowledged batch is readable from node 0
    And node 0 holds exactly the writer's acknowledged batches

  Scenario: A Community node keeps a scoped token to its prefix
    Given a 1-node cluster with 1 MiB segments, where tenant "acme" holds a token for "acme/" and peers have their own token
    When a writer appends 5 batches of 500 bytes to stream "other/session-9" with 1 copy
    Then the tenant "acme" is refused an append to stream "acme-not/session-1" and nothing is stored
    And the tenant "acme" is refused a read and a live feed of stream "other/session-9"

  Scenario: A Community node serves an owned stream, one node being a majority of one, and keeps its fence across a restart
    Given a 1-node cluster with 1 MiB segments
    When owner "first" takes stream "session-1" over
    And owner "first" appends 5 events to stream "session-1"
    And owner "second" takes stream "session-1" over
    And node 0 is killed and restarted
    Then owner "first"'s next append to stream "session-1" is refused, as another owner took over
    When owner "second" appends 3 events to stream "session-1"
    Then owner "second" reads every acknowledged event of stream "session-1" at its number, 8 of them
