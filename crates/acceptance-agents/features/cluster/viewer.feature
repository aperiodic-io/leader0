@cluster @viewer @http
Feature: A page follows a stream through a share link
  A tenant shares one stream as a read-only link, for a week at most. A page with the link and
  no token reads, tails and digests exactly that stream through the service's gateway, from an
  origin the operator lists in `cors_origins`. The link reads nothing else and writes nothing,
  and it is refused once it expires, or once the key that gave it is revoked: a page that
  follows it is told so. A link names its key by the digest of its secret, never the
  secret. A new `share_secret` refuses every link at once, the emergency stop. The gateway
  keeps no record of a link: one given before a restart reads after it.

  Scenario: A share link follows its stream from a page, through the gateway's restart and a node down
    Given a 3-node cluster with 1 MiB segments
    And the service's gateway where tenant "acme" holds a token for "acme/", giving share links and answering pages from "https://app.example"
    When a client with no SDK posts a session of 3 requests to stream "acme/session-1" as tenant "acme"
    And tenant "acme" shares stream "acme/session-1" for 3600 seconds as link "l"
    Then a page from "https://app.example" loads the viewer
    When a page from "https://app.example" follows stream "acme/session-1" with link "l"
    And a client with no SDK posts a session of 2 requests to stream "acme/session-1" as tenant "acme"
    Then the page has 5 events of stream "acme/session-1", and the gateway allowed its origin
    When the gateway is killed and restarted
    And node 2 is stopped
    Then a page from "https://app.example" reads 5 events of stream "acme/session-1" with link "l"
