@cluster @a2a @http
Feature: Agents call an agent over A2A, and its tasks are streams
  The service's gateway serves an agent at `/a2a/<agent>`, the Agent2Agent protocol's
  JSON-RPC endpoint (1.0), under the tenant's token: `<agent>` is a prefix the token writes,
  and its card is at `/a2a/<agent>/.well-known/agent-card.json`. A message makes a task, whose
  state and history are a stream of the agent's, and is queued in the agent's inbox stream.
  The agent's worker reads the inbox as any stream and writes the task with
  `leader0.UpdateTask`: a status, or an artifact. A caller reads the task, or streams its
  updates, from any gateway, before and after a gateway restarts.

  Scenario: A task canceled while its worker works, with a node down, ends canceled and takes no later update
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When the A2A Python SDK sends message "m-cancel" to agent "acme/a2a/echo" as tenant "acme"
    And the worker of agent "acme/a2a/echo" takes its task and marks it working as tenant "acme"
    And node 1 is killed
    And the A2A Python SDK cancels the task as tenant "acme"
    Then the worker's update completing the task is refused as tenant "acme": the task is canceled
    When the killed node is started
    Then the A2A Python SDK reads the task canceled as tenant "acme"
