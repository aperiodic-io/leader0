- The node's `streams.redb` no longer grows with every write after an idle stream was read back from
  it: the read ends when it has read, so the pages freed since are used again. Before, one stayed
  open until the next checkpoint, up to 10 s, and a node of many owned streams kept a file of
  gigabytes, and the RAM that goes with it, for megabytes of records.
