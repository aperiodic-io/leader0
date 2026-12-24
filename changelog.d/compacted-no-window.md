- A compacted stream has no dedup window, whatever `dedup_window_ms` says: its nodes announce
  none, so consumers deliver every put of a key, and the archive and the table export hold every
  one.
