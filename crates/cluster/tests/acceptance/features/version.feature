@community @core
Feature: A node's binary says which release it is
  An operator, and the release's own check of its images and archives (release.yml), asks a
  node's binary which release it is: `leader0-node --version` (Core) and
  `leader0-node-community --version` print the binary's name and the release, as the workspace's
  Cargo.toml has it, and exit 0 without a config or a data directory.

  Scenario: The node's binary prints its name and its release
    Then the node's binary run with --version prints its name and the release's version, and exits 0
