Feature: A node built without the agents' addon refuses their settings and requests, by name
  Core's node (`leader0-node-single`) has no extents class, so a config that asks for one is refused,
  by the setting's name, before the node writes anything, and an agent request is refused by
  name: every build decodes it, none without the addon serves it. The two builds share their
  formats: each opens the data directory the other wrote.

  Scenario: A node without agents refuses a config with an extents class, before it writes anything
    Given nodes of the build without agents
    And a 1-node cluster with 1 MiB segments
    When node 0 is stopped
    And node 0's config asks for an extents class "acme/*", with a data directory that does not exist yet
    Then node 0 refuses to start, saying "extents is not in this build"
    And node 0's data directory does not exist

  Scenario: A node without agents refuses a request for an extents event, by name
    Given nodes of the build without agents
    And a 1-node cluster with 1 MiB segments
    Then a client asking node 0 for one event of stream "acme/session-1" is told an event read is not in this build
    When a writer appends 200 batches of 2000 bytes with 1 copy
    Then every acknowledged batch is readable from node 0

  Scenario: A node without agents serves the data directory a node with agents wrote, and back, unchanged
    Given a 1-node cluster with 1 MiB segments
    When a writer appends 200 batches of 2000 bytes with 1 copy
    And writer "w" of stream "churn" starts 20 times, an event each start, while a reader of group "g" reads along
    And the reader commits
    And node 0 is restarted on the build without agents
    Then every acknowledged batch is readable from node 0
    And a cursor reads every batch of stream "s" from every node
    And an event writer "w" of stream "churn" sends as a new start is read by the reader, and by a reader of group "g" resumed from its commit
    When node 0 is restarted on the build with agents
    Then every acknowledged batch is readable from node 0
    And a cursor reads every batch of stream "s" from every node
