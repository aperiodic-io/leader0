- The `enterprise` build feature of `leader0-node` and `leader0-export` is gone. A config read by serde alone
  (`NodeConfig::single`, a library caller's) takes one copy of a stream; a config file read by
  `NodeConfig::parse` takes the lesser of three and the nodes it counts, as before. The node's
  tests that only the Enterprise build ran (the control plane's tokens and audit stream) are gone with it.
