@node-keys
Feature: A key for each node
  A node signs its hello to a peer with its own key, and the list of nodes says whose key is whose.
  A machine that was taken is refused, and asked nothing, once its key is out of the list; the other nodes keep their
  keys and the cluster's token (crates/models/src/node_keys.rs).

  @cluster
  Scenario: A node whose key the operator takes out of the list is refused by the others, which go on
    Given a 3-node cluster with 1 MiB segments
    When the operator gives each node a key, and every node the list with their keys
    And the operator sets "require_node_keys" in node 0's config
    And node 0 is killed and restarted
    And the operator sets "require_node_keys" in node 1's config
    And node 1 is killed and restarted
    And a writer appends a batch to stream "s" through node 2 with 3 copies
    And the cluster has settled
    And the operator gives every node the list without node 2's key, by force
    Then within 20 seconds an append through node 2 that asks for 2 copies is not acknowledged
    # (node 2 is still in the list of nodes: it is sent nothing, and its word counts for no copy)
    And within 20 seconds an append through node 0 that asks for 3 copies is not acknowledged
    When a writer appends a batch to stream "t" through node 0 with 2 copies
