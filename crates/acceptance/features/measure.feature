Feature: measure
  @cluster @measure @nightly
  Scenario: silences
    Given a 3-node cluster with 4 MiB segments
    When the silences of its producers are measured
