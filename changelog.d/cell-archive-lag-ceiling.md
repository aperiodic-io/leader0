- A cell's node says it is behind the archive from the first millisecond an entry is owed:
  `leader0_archive_lag_seconds` is rounded up, and a new gauge,
  `leader0_archive_owed_entries`, counts the entries from the oldest one owed to the newest
  applied. Both read 0 only when the archive has everything.
