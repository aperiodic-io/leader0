@cluster @config
Feature: A node's config holds what the cell serves, and a setting it does not is refused by name
  An operator writes a node's config with `leader0-node init`, and edits it by hand. At its start
  the node refuses, by name and before it serves, a setting that was dropped, one a cell has not
  built yet, one of the leaderless mesh the releases before ran, and one it does not know: each
  says which it is, so the operator is never left to think the node does what it does not.
  (docs/ARCHITECTURE.md, "Not built yet"; docs/SIMPLIFICATION.md)

  Scenario Outline: A node whose config sets <field> refuses to start, saying it is <said>
    Given a 1-node cluster with 1 MiB segments
    When node 0 is stopped
    And the operator writes "<field>": <value> into node 0's config
    Then node 0 refuses to start, saying "<field>: <said>"

    Examples:
      | field                      | value | said          |
      | copy_ratio                 | 0.5   | dropped       |
      | compacted_stream_bytes_max | 4096  | dropped       |
      | flush_delay_ms             | 5     | not built yet |
      | node_key                   | "k"   | not built yet |
      | require_node_keys          | true  | not built yet |
      | repair_interval_ms         | 60000 | the mesh's    |
      | retention_hourz            | 1     | not a setting |
      | archive                    | {"url": "file:///nowhere"} | dropped: object_store took its place |
      | packs                      | {"url": "file:///nowhere"} | dropped: the packs store is gone |
      | tls                        | {"cert": "c", "key": "k", "cas": "a"} | unknown field `cas` |

  Scenario: A node whose class of streams is compacted refuses to start, saying compacted streams are dropped
    Given a 1-node cluster with 1 MiB segments
    When node 0 is stopped
    And the operator writes "compacted": true into the class "acme/*" of node 0's config
    Then node 0 refuses to start, saying "streams.acme/*.compacted: dropped"

  Scenario Outline: A node whose class of streams sets <field> refuses to start, saying it is <said>
    Given a 1-node cluster with 1 MiB segments
    When node 0 is stopped
    And the operator writes "<field>": <value> into the class "acme/*" of node 0's config
    Then node 0 refuses to start, saying "streams.acme/*.<field>: <said>"

    Examples:
      | field               | value | said          |
      | pack                | true  | dropped       |

  Scenario Outline: A node whose class is tiered without what it needs refuses to start, saying what it lacks
    Given a 1-node cluster with 1 MiB segments
    When node 0 is stopped
    And the operator writes "<field>": <value> into the class "acme/*" of node 0's config
    Then node 0 refuses to start, saying "streams.acme/*.<said>"

    Examples:
      | field               | value | said                                                                                                    |
      | tier                | true  | tier: a tiered class is kept in the object store past its age on the disk, and the node has no object_store |
      | remote_retention_ms | 60000 | remote_retention_ms is how long the object store keeps a tiered class                                   |

  Scenario Outline: A node whose extents class sets <field> refuses to start, saying the class is kept whole
    Given a 1-node cluster with 1 MiB segments, where stream "acme/*" is extents
    When node 0 is stopped
    And the operator writes "<field>": <value> into the class "acme/*" of node 0's config
    Then node 0 refuses to start, saying "streams.acme/*.<field>: <said>"

    Examples:
      | field           | value | said                                                    |
      | retention_ms    | 60000 | an extents class is kept whole, till it is deleted      |
      | retention_bytes | 4096  | an extents class is kept whole, till it is deleted      |
      | owned           | true  | an extents class takes no owner                         |

  Scenario: A node whose extents class meets the node's own byte cap refuses to start, saying the cap would cut it
    Given a 1-node cluster with 1 MiB segments, where stream "acme/*" is extents
    When node 0 is stopped
    And the operator writes "retention_bytes": 4194304 into node 0's config
    Then node 0 refuses to start, saying "retention_bytes: the node's cap would cut streams.acme/*"

  Scenario: A node that exports its spans as otel_traces from a class that is not extents refuses to start
    Given a 1-node cluster with 1 MiB segments
    When node 0 is stopped
    And the operator writes "export": {"url": "file:///nowhere", "kind": "otel_traces"} into node 0's config
    And the operator writes "export": true into the class "acme/*" of node 0's config
    Then node 0 refuses to start, saying "export.kind otel_traces reads the spans the gateway stores, encoded: the class needs extents: true"

  Scenario: A node that exports its spans as otel_traces from an extents class starts and serves
    Given a 1-node cluster with 1 MiB segments, where stream "acme/*" is extents
    When node 0 is stopped
    And the operator writes "export": {"url": "file:///tmp/leader0-otel-traces-config-scenario", "kind": "otel_traces"} into node 0's config
    And the operator writes "export": true into the class "acme/*" of node 0's config
    And node 0 is started
    And a writer appends 5 batches of 1000 bytes to stream "plain" with 1 copy
    Then a cursor reads every batch of stream "plain" from every node

  Scenario: A node told to back itself up to a file says the archive does it
    Given a 1-node cluster with 1 MiB segments
    Then the operator running "leader0-node backup" on node 0's config is told "no backup in a cell: dropped"
