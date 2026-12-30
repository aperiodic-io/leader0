# The perf gates

Two gates compare a pull request with its merge base, both in `.github/workflows/perf-gate.yml`.

- **Wall-clock** (`gate.py`, job `perf-gate`): the built node, bench, storage example and Go SDK
  test binary, run base and head alternately on one runner. It sees everything a run does:
  syscalls, fsync, threads, the network, stalls. It is noisy on a shared runner, so a row fails
  only below 15% (the docstring of `gate.py` says how it is judged).
- **Instructions** (`instructions.py`, job `instructions`): small CPU paths of one process,
  counted in instructions per operation by valgrind's cachegrind. Identical code counts the same
  on any runner (to the instruction, run after run), so a bench fails over 2% (below).

## The instruction-count gate

`crates/bench/src/bin/instructions.rs` holds the benches. Each is a fixed operation, done n times
on inputs its setup made:

| bench | one operation |
|---|---|
| `batch_encode`, `batch_parse` | a wire batch of 100 events of 256 bytes encoded; parsed and its checksum checked |
| `trace_encode`, `trace_decode` | an agent's next turn through the trace codec (zstd, on its chain's previous event) |
| `record_encode`, `record_decode` | a storage group of 100 records of 2,700 bytes framed; decoded, each record's CRC-32C checked |
| `log_append` | a group of 10 records of 256 bytes appended to the log (`Log::append`) |
| `table_insert`, `table_find` | a stream's row made in the cell's table; a name looked up among 4,000 |
| `snapshot_row` | a stream of three writers' logs written as a snapshot's row (`seg::put_row`) |

The gate runs each bench under `valgrind --tool=cachegrind --cache-sim=no` for n operations and
for 2n, and takes the difference over n: the process's start and the bench's setup, the same in
both runs, cancel. Base and head take a few seconds each a bench.

```
cargo build --release -p leader0-bench --bin instructions   # a side: DIR/instructions
python3 bench/perf-gate/test_instructions.py
python3 bench/perf-gate/instructions.py --base <dir> --head <dir> [--threshold 0.02]
```

A bench fails when:

- its count is over 2% above the base's (`regressed`);
- it is under half the base's (`dropped`): an operation the compiler optimised away, or a bench
  emptied of its work. If the drop is meant, an optimisation or a smaller workload, bump the
  bench's generation in `BENCHES`: a bench whose generation differs from the base's is reported
  as `re-baselined` and compared with nothing, once;
- it counts no instructions at all (`no work`), whatever its generation;
- the base has it and the head does not (`gone`): a rename, a removal, a listing that prints
  nothing, or a head with no binary. Keep a bench's name; a removal fails the gate, and its
  reviewer accepts that knowingly.

A bench the head adds is `new`, and passes. A merge base from before the gate has no benches: the
head's are all new, and nothing is judged.

Each side runs its own `instructions.rs`: the base's benches as the base wrote them. A pull request
that changes what a bench does (a smaller input, fewer records) compares different work, and the
gate cannot tell that from a change of the code under it. Review a change of `instructions.rs` as
a change of the measure: one that changes a bench's work much bumps its generation.

### What it cannot see

It counts the user-space instructions of one process, close to what `perf stat -e instructions:u`
counts. So it does not see:

- the kernel's work: syscalls, `fsync`, page faults. `log_append` counts the log's own work, not
  its fsync;
- time spent waiting: on a disk, a lock, the network, another node;
- cache misses, branch mispredictions and memory bandwidth: two paths of the same count can take
  very different times;
- threads: valgrind runs one at a time, so contention and parallel speedups are invisible.

Those stay the wall-clock gate's: its latency, fsync, stall and cluster rows.
