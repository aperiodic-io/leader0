- The Rust and Go clients refuse a read's answer with bytes after its last batch (fewer than a
  length's four), as damage; they had read it as the end. Both now run the shared corpus of damage
  (`clients/conformance/damaged.json`) and name every scenario of `scenarios.json`.
