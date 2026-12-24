- A retention pass that drops many segments no longer holds the store's lock for long: what it
  asked of each writer log in memory grew with the cube of the log's segments (0.16 s for a log of
  1,300 segments, during which appends, reads and `/metrics` waited), and is now asked once.
