@cluster @owned @http
Feature: A client with no SDK owns a stream over HTTP
  A tenant's client claims a session's stream through the service's gateway, which takes it
  over as the stream's owner on the client's behalf and holds that owner. The client's
  appends say its claim's epoch (`Leader0-Owner-Epoch`) and take the stream's next sequence
  numbers, 0, 1, 2 and on. A newer claim fences it. A gateway that does not hold the owner of
  the client's epoch (restarted, or another one) never appends under it: it answers 409
  `reclaim`, and the client claims again, holding every event acknowledged before.

  Scenario: A client claims a stream and its events take the next sequence numbers, with a node down
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When client "first" claims stream "acme/session-1" over HTTP as tenant "acme", holding every event acknowledged
    And client "first" appends 5 events to stream "acme/session-1" over HTTP
    And client "first" appends 3 encoded events to stream "acme/session-1" over HTTP
    And node 2 is stopped
    And client "first" appends 5 events to stream "acme/session-1" over HTTP
    And client "second" claims stream "acme/session-1" over HTTP as tenant "acme", holding every event acknowledged
    Then client "second"'s next event to stream "acme/session-1" takes sequence number 13

  Scenario: An append answered is read at once by any reader, with a node down
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When client "first" claims stream "acme/session-9" over HTTP as tenant "acme", holding every event acknowledged
    Then each of client "first"'s next 20 events to stream "acme/session-9" over HTTP is read at once by 2 readers as tenant "acme"
    When node 2 is stopped
    Then each of client "first"'s next 10 events to stream "acme/session-9" over HTTP is read at once by 2 readers as tenant "acme"

  Scenario: Everyone reads and tails back an owned stream's events, plain and encoded, over two claims and with a node down
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When client "first" claims stream "acme/session-6" over HTTP as tenant "acme", holding every event acknowledged
    And client "first" appends 3 events to stream "acme/session-6" over HTTP
    And client "first" appends 2 encoded events to stream "acme/session-6" over HTTP
    And client "second" claims stream "acme/session-6" over HTTP as tenant "acme", holding every event acknowledged
    And client "second" appends 2 encoded events to stream "acme/session-6" over HTTP
    And client "second" appends 1 events to stream "acme/session-6" over HTTP
    And node 2 is stopped
    Then a read of stream "acme/session-6" over HTTP as tenant "acme" gives back every event the clients appended, whole and in order
    And a tail of stream "acme/session-6" over HTTP as tenant "acme" gives back every event the clients appended, whole and in order

  Scenario: A claim is told the stream's checkpoint and the handoff left last, with a node down
    A client writes a checkpoint of its state, then hands the stream off with a note. The next
    claim, by whoever claims, is told both, and everyone reads both back as events.
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/"
    When client "first" claims stream "acme/session-9" over HTTP as tenant "acme", holding every event acknowledged
    And client "first" appends 2 events to stream "acme/session-9" over HTTP
    And client "first" writes a checkpoint to stream "acme/session-9" over HTTP
    And client "first" appends 1 events to stream "acme/session-9" over HTTP
    And client "first" hands stream "acme/session-9" off to "reviewer" over HTTP, noting "over to you"
    And node 2 is stopped
    And client "second" claims stream "acme/session-9" over HTTP as tenant "acme", holding every event acknowledged
    Then client "second"'s claim of stream "acme/session-9" was told its checkpoint and client "first"'s handoff to "reviewer", noting "over to you"
    And client "first"'s next append to stream "acme/session-9" over HTTP is answered 409, saying code "fenced" and client "second"'s epoch
    And a read of stream "acme/session-9" over HTTP as tenant "acme" gives back every event the clients appended, whole and in order
