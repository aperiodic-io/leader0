- A Go reader with a dedup window that starts past events, like a Rust one, no longer waits for repair
  behind a node that misses a batch in the middle: it reads its window back from the next node.

- A Rust or Go reader no longer skips an event whose dedup id it had read back, more than a window
  before, from a batch whose node said no time of it: the id was held by the reader's own clock
  after a node's time came.
