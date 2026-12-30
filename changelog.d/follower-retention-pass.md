- A follower counts its retention passes (`leader0_retention_seconds_count`) once it has applied
  the cell's last drop, though its own log is a little past its cap: only the leader decides
  drops, by its own log, and a quiet cell sends no further one. Before, its count stopped for good.
