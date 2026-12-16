# Per-stream consensus experiments

Standalone Linux workspace. Use the repository toolchain, protoc and Python 3.
Allow at least 7 GiB of free RAM for the million-instance runs, plus build space.
Each script builds in release mode. Run one at a time.

```sh
./run.sh > fresh-original.csv
./alternatives.sh > fresh.csv
python3 summary.py < fresh.csv
./groups.sh > fresh-groups.csv
python3 summary.py < fresh-groups.csv
./upstream-tests.sh
./upstream.sh  # optional, authenticated GitHub CLI
```

The checked-in CSVs are the original pair (samples), expanded comparison
(alternatives) and live three-member OpenRaft clusters (groups). For the
deterministic probes alone, run `cargo run --release --locked --bin alternatives`.
See checks.txt for three runs. The QuePaxa driver comes from the published
example with a partition switch added under its MIT license.

RSS counts one local object per item in alternatives. The register sample
clones a populated acceptor. The log samples build empty engines. The groups
experiment counts all three replicas together, including tasks and in-process
RPCs. It checks each write response and a write after losing the first
group's leader. All disks and links in these probes are simulated or in memory.
No timing here measures a stable-storage acknowledgement.

To reproduce the negative control on a disposable checkout, change
`_ => Change::Keep` in src/bin/alternatives/register.rs to
`_ => Change::Set(want)`. The paused claim overwrites the writer.
