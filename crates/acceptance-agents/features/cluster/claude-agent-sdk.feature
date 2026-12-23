@cluster @http @durable
Feature: A Claude Agent SDK session outlives the machine it ran on and a node
  An agent of the Claude Agent SDK gives it a Leader0 session store, and the SDK mirrors the
  session's transcript there as it goes. The machine is lost, a node too, and another machine
  goes on with the project's latest session. Claude Code is a stand-in here, with no model: it
  answers a turn with how many entries its transcript holds.

  Background:
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where key "k1" of tenant "acme" is a token for "acme/"

  Scenario Outline: The latest session of a project by the <first> SDK is resumed whole by the <then> SDK on another machine, after a node is killed mid-turn and then the agent's machine
    When agent "old", a client of the <first> Claude Agent SDK on a Leader0 session store, runs turn "an older one" in a new session with key "k1"
    And agent "a", a client of the <first> Claude Agent SDK on a Leader0 session store, runs turns "hi" and "plan" in a new session with key "k1"
    And agent "a" starts turn "hold: act", its model waiting
    And node 1 is stopped
    And agent "a"'s model answers
    Then agent "a" was answered "heard 5: hold: act"
    When agent "a"'s process is killed
    And node 1 is started
    And node 0 is killed and restarted
    And agent "b", a client of the <then> Claude Agent SDK on a Leader0 session store, runs turn "go on" in the latest session with key "k1"
    Then agent "b" was answered "heard 7: go on"
    And the <then> Claude Agent SDK lists the project's sessions with key "k1", latest first: turns "hi", "plan", "hold: act" and "go on", then turn "an older one"

    Examples:
      | first      | then       |
      | Python     | TypeScript |
      | TypeScript | Python     |
