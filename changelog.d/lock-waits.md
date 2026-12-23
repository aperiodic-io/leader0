- An append no longer waits for a walk of the readers' positions (a scrape, a snapshot), nor takes
  the dedup window's lock on a node without `dedup_window_ms`. `/metrics` says what appends wait for
  in the node: `leader0_lock_wait_seconds{lock}`, and `leader0_lock_hold_max_seconds{lock,caller}`,
  the longest hold since the last scrape by the place in the code that held it.
