@cluster @http @durable
Feature: A LangGraph thread outlives the process that ran it and a node
  A graph compiled with a Leader0 checkpointer stores each step of a thread, and the values that
  its tasks wrote. It is interrupted to ask a person, the process is killed and a node lost, and
  another process resumes the thread where it waited. The model is a stand-in here: it answers a
  turn with how many messages the thread holds.

  Background:
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where key "k1" of tenant "acme" is a token for "acme/"

  Scenario Outline: An interrupted thread of a <language> graph is resumed by another process after its own is killed and a node is lost
    When agent "a", a <language> LangGraph graph on an exclusive Leader0 checkpointer, runs turns "hi" and "ask deploy" in thread "t1" with key "k1"
    Then agent "a" was answered "waits: deploy"
    When agent "a"'s process is killed
    And node 1 is stopped
    And agent "b", a <language> LangGraph graph on an exclusive Leader0 checkpointer, runs turn "resume yes" in thread "t1" with key "k1"
    Then agent "b" was answered "deploy: yes"
    When node 1 is started
    And node 0 is killed and restarted
    And agent "c", a <language> LangGraph graph on an exclusive Leader0 checkpointer, runs turn "go on" in thread "t1" with key "k1"
    Then agent "c" was answered "heard 5: go on"

    Examples:
      | language   |
      | Python     |
      | TypeScript |
