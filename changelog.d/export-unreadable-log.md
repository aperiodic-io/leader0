- The export goes on past a stream whose stored batch does not read (a damaged entry): the other
  streams of its table are exported, the pass says which log did not read, and that log waits where
  it stands, exported once it reads again. Before, one such entry stopped the whole table.
