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
      | tier                | true  | not built yet |
      | remote_retention_ms | 60000 | not built yet |

  Scenario: A node told to back itself up to a file says the archive does it
    Given a 1-node cluster with 1 MiB segments
    Then the operator running "leader0-node backup" on node 0's config is told "no backup in a cell: dropped"
