- A node hands off several streams at once when a new list of nodes moves them, and
  `repair_bytes_per_sec` in its config bounds the bytes a second it copies for that and fetches for
  its repair (0, the default: no bound). `leader0_handed_off_bytes_total` counts what it handed off,
  and `leader0_streams_released_total` each stream as it is given up, no longer at a pass's end.
