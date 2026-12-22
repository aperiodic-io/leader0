@cluster @agui @http
Feature: An agent's AG-UI thread, stored, replayed on any device, and steered
  An agent posts its AG-UI events (RUN_STARTED, TEXT_MESSAGE_*, TOOL_CALL_*, STATE_*,
  RUN_FINISHED, ...) to a thread through the service's gateway. The thread is an owned stream
  of the tenant's, `<prefix>agui/<thread>`. Any device reads it as AG-UI's server-sent events,
  from its start or an offset, and live; a device that drops reconnects with its last id and
  reads on from there. A device steers the running agent by posting input (user messages, and
  interrupts resolved) into the thread, which the agent follows as it follows the thread.

  Scenario: An agent's run is replayed on any device from its start, with a node down
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/", giving share links and answering pages from "https://app.example"
    When the agent of tenant "acme" posts a run of 2 text messages to thread "t1"
    And node 2 is stopped
    Then a device of tenant "acme" reads thread "t1" from its start and gets each event the agent posted, in order
    And a device of tenant "acme" reads thread "t1" from offset 3 and gets each event the agent posted from there, in order
