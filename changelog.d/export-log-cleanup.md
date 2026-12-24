- A Delta export whose last read commit is gone from the table's log (Delta's log cleanup deletes
  the commits a checkpoint covers) reads the table again before it commits.
