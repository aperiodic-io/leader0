- A cell node aborts when the thread that commits its log panics, so its supervisor restarts it whole,
  where it kept answering reads and took writes it never synced. A node that finds that thread gone
  stops with the log's fatal status.
