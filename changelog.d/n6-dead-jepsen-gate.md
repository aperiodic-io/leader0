- Jepsen: the `membership` nemesis and the `--durability` and `--flush-delay-ms` options are
  gone (a cell refused both: its members do not change, and it has no write caching);
  `--nemesis membership` is refused as an unknown fault. The perf gate drops its 9 probes for
  merge bases older than the repository, and a Go SDK run with no benchmark fails its row.
