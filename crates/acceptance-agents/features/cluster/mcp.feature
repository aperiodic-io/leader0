@cluster @mcp @http
Feature: Agents reach their streams over MCP
  The service's gateway serves its HTTP door's streams to agents at `POST /mcp`, the Model
  Context Protocol's endpoint, under the tenant's token. An agent of the 2026-07-28 revision
  calls the tools with no session: `append`, `read`, `wait`, `list_streams`, `claim` and
  `append_owned`, each the door's own request, and reads a stream as the resource
  `leader0://streams/{name}`. An agent of the 2025-11-25 revision initializes first, and is
  given no session either.

  Scenario: Two agents exchange messages through the tools while a node is killed, each message once and in order
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When agent "alice" sends 3 messages to agent "bob" over MCP as tenant "acme"
    And agent "bob" waits for its messages over MCP and answers each
    And node 1 is killed
    And agent "alice" sends 3 messages to agent "bob" over MCP as tenant "acme"
    And agent "bob" waits for its messages over MCP and answers each
    Then agent "alice" reads 6 answers over MCP, each once and in order
    And agent "alice" lists streams "acme/agents/alice" and "acme/agents/bob" over MCP
    And agent "alice" reads the resource "leader0://streams/acme/agents/bob" and finds 6 messages
    And agent "alice"'s digest of stream "acme/agents/bob" over MCP is the gateway's digest of it

  Scenario: An agent owns a stream through the tools, and a second claim fences the first
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When the operator gives every node the list of all 3 nodes, where the streams "acme/*" are owned
    When agent "first" claims stream "acme/owned-1" over MCP and appends 3 events as its owner
    And node 2 is killed
    And agent "second" claims stream "acme/owned-1" over MCP and appends 2 events as its owner
    And agent "second" forks stream "acme/owned-1" at 4 to "acme/owned-1-b" over MCP and appends to the fork as its owner
    Then agent "first"'s next owned append over MCP is the tool's error, saying code "fenced"

  Scenario: A cancel racing completion ends a task one way, with a node down
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When the operator gives every node the list of all 3 nodes, where the streams "acme/mcp-tasks/*" are owned
    And node 1 is killed
    And an agent that declares tasks starts "wait" on stream "acme/tasks-2" for 20000 ms as a task
    And the agent cancels its task
    And agent "bob" sends 1 message to stream "acme/tasks-2" over MCP as tenant "acme"
    Then the agent's task is "cancelled", and still is a second later
    When an agent that declares tasks starts "wait" on stream "acme/tasks-3" for 20000 ms as a task
    And agent "bob" sends 1 message to stream "acme/tasks-3" over MCP as tenant "acme"
    Then the agent's task is "completed", and still is a second later
    When the agent cancels its task
    Then the agent's task is "completed", and still is a second later
