@dev
Feature: One command runs a node and its door on a developer's machine
  A developer with no cluster and no config runs `leader0-gateway-community dev` in a directory. It keeps
  a Community node's data under `./.leader0`, serves the HTTP door on a loopback address, and
  prints the variables the quickstart reads: the door's URL and a key for the streams under
  `dev/`. The node is a process of its own that `dev` starts and ends with: what it
  acknowledged is still there after either is killed and `dev` is run again, with the same key.
  It serves beyond the machine only when told to with `--listen`.

  Scenario: leader0-gateway-community dev serves the quickstart and keeps what it acknowledged across a kill
    When the developer runs "leader0-gateway-community dev" in an empty directory
    Then it prints the door's URL on a loopback address, a key for the streams under "dev/" and the viewer's link
    And every block of the quickstart runs as it is printed, against what it printed
    And the sh blocks of docs/DURABLE-STREAMS.md run as they are printed, and print what the page says
    When a client with no SDK appends 5 events to stream "dev/session-1" with the printed key
    And the developer's "leader0-gateway-community dev" is killed and run again in the same directory
    Then the node the killed run started is gone
    And it prints the same key as before
    And a client with no SDK reads the 5 events from stream "dev/session-1" with the printed key
    And the HTTP door answers 403 to a read of stream "acme/session-1" with the printed key

  Scenario: leader0-gateway-community dev refuses an address beyond the machine without --listen
    When the developer runs "leader0-gateway-community dev" on address 0.0.0.0 in an empty directory
    Then it refuses to start, saying "Add --listen to serve beyond this machine", having written nothing
    And nothing listens on the port
    When the developer runs "leader0-gateway-community dev --listen" on address 0.0.0.0 in an empty directory
    Then a client with no SDK appends 5 events to stream "dev/session-1" with the printed key

  Scenario: an interrupt drains the node and ends dev
    When the developer runs "leader0-gateway-community dev" in an empty directory
    And a client with no SDK appends 5 events to stream "dev/session-1" with the printed key
    And the developer presses Ctrl-C
    Then dev ends with status 0, and its node is gone
    And the node's log says "drained: it stops"
    When the developer runs "leader0-gateway-community dev" again in the same directory
    Then a client with no SDK reads the 5 events from stream "dev/session-1" with the printed key

  Scenario: a node that dies ends dev, which says so
    When the developer runs "leader0-gateway-community dev" in an empty directory
    And the developer's node is killed
    Then dev ends with status 137, saying "the node ended"

  Scenario: dev with no node binary says where it looked and writes nothing
    When the developer runs "leader0-gateway-community dev --node-bin /nowhere/node" in an empty directory
    Then it refuses to start, saying "no node binary at /nowhere/node", having written nothing
