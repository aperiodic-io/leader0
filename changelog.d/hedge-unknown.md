- The Rust SDK and the gateway no longer take an `Unknown` answer for a node's round-trip time.
  A node that answered late that it did not know delayed every later append to it by that long,
  where the append is now sent to the next node after the usual hedge delay.
