@viewer @http
Feature: A page follows a stream through a share link
  A tenant shares one stream as a read-only link, for a week at most. A page with the link and
  no token reads, tails and digests exactly that stream through the service's gateway, from an
  origin the operator lists in `cors_origins`. The link reads nothing else and writes nothing,
  and it is refused once it expires, or once the key that gave it is revoked: a page that
  follows it is told so. A link names its key by the digest of its secret, never the
  secret. A new `share_secret` refuses every link at once, the emergency stop. The gateway
  keeps no record of a link: one given before a restart reads after it.

  Scenario: A share link follows its stream from a page, through the restart of the gateway and of the node
    Given a 1-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/", giving share links and answering pages from "https://app.example"
    When a client with no SDK posts a session of 3 requests to stream "acme/session-1" as tenant "acme"
    And tenant "acme" shares stream "acme/session-1" for 3600 seconds as link "l"
    Then a page from "https://app.example" loads the viewer
    When a page from "https://app.example" follows stream "acme/session-1" with link "l"
    And a client with no SDK posts a session of 2 requests to stream "acme/session-1" as tenant "acme"
    Then the page has 5 events of stream "acme/session-1", and the gateway allowed its origin
    When the gateway is killed and restarted
    And node 0 is killed and restarted
    Then a page from "https://app.example" reads 5 events of stream "acme/session-1" with link "l"

  Scenario: A share link reads nothing but its stream, and writes nothing
    Given a 1-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/", giving share links and answering pages from "https://app.example"
    When a client with no SDK posts a session of 1 requests to stream "acme/session-1" as tenant "acme"
    And a client with no SDK posts a session of 1 requests to stream "acme/session-10" as tenant "acme"
    And tenant "acme" shares stream "acme/session-1" for 3600 seconds as link "l"
    Then link "l" is refused 403 reading stream "acme/session-10"
    And link "l" is refused 403 tailing stream "acme/session-2"
    And link "l" is refused 403 digesting stream "acme/session-10"
    And link "l" is refused 403 posting to stream "acme/session-1"
    And link "l" is refused 403 deleting stream "acme/session-1"
    And link "l" is refused 403 claiming stream "acme/session-1"
    And link "l" is refused 403 sharing stream "acme/session-1"
    And a page from "https://app.example" reads 1 events of stream "acme/session-1" with link "l"
    And a page reads the digest of 1 events of stream "acme/session-1" with link "l"

  Scenario: A share link is refused once it expires, and a page following it is told so
    Given a 1-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/", giving share links and answering pages from "https://app.example"
    When a client with no SDK posts a session of 1 requests to stream "acme/session-1" as tenant "acme"
    And tenant "acme" shares stream "acme/session-1" for 3 seconds as link "l"
    And a page from "https://app.example" follows stream "acme/session-1" with link "l"
    Then a page from "https://app.example" reads 1 events of stream "acme/session-1" with link "l"
    And the page's tail of 1 events ends, saying why, within 30 seconds
    And link "l" is refused 401 reading stream "acme/session-1"

  Scenario: A preflight from a listed origin is allowed, and one from another origin is not
    Given a 1-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/", giving share links and answering pages from "https://app.example"
    Then a preflight from "https://app.example" is answered 204, allowing that origin
    And a preflight from "https://evil.example" is answered 403, allowing no origin

  Scenario: Share links are read with a token of their own, which the nodes let read the shared streams alone
    The operator gives share links' reads a token of their own (`node_tokens.shares`), scoped in
    the nodes' config to the streams its tenants share: a link to one of them reads it, and a
    link to any other stream reads nothing, whatever the gateway signed.
    Given a 1-node cluster with 1 MiB segments
    And the nodes also take token "tok-shares", which reads "acme/public/" alone
    And the service's gateway where tenant "acme" holds a token for "acme/", giving share links and answering pages from "https://app.example", reading them with token "tok-shares"
    When a client with no SDK posts a session of 2 requests to stream "acme/public/session-1" as tenant "acme"
    And a client with no SDK posts a session of 1 requests to stream "acme/session-2" as tenant "acme"
    And tenant "acme" shares stream "acme/public/session-1" for 3600 seconds as link "p"
    And tenant "acme" shares stream "acme/session-2" for 3600 seconds as link "s"
    Then a page from "https://app.example" reads 2 events of stream "acme/public/session-1" with link "p"
    And link "s" is refused 502 reading stream "acme/session-2"
