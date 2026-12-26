- A node that starts to serve checks its disk: it times a few synced writes to each data
  directory and, where the drive has a volatile write cache, looks whether the kernel counted a
  flush. `disk_check` says what it does when it did not: `"warn"` (the default), `"refuse"` to
  start, or `"off"`. `/metrics` has `leader0_disk_sync_seconds` and `leader0_disk_flushes`. The
  check can show that flushes are lost, never that none are (docs/ARCHITECTURE.md, "The disk
  check").
