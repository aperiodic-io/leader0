#!/usr/bin/env python3
"""Wall-clock perf gate: a pull request's binaries against its merge base's, on one runner.

Each metric runs base and head alternately (ABAB...) so that runner noise hits both, and
judges two estimates, each blind to a different noise:
- the best runs: noise on a shared runner (another VM's fsyncs, CPU steal, the same CI
  run's other jobs) only ever slows a run down, so the best run is the stable estimate, until
  one side happens to get the only quiet moment;
- the median of the pairs' ratios (head run i / base run i, run back to back): a busy moment
  hits both runs of a pair, and the median drops the pairs it hit one side of.
A metric regresses when both are below (1 - threshold). One that does runs the same number of
pairs again and is judged on all of them, so a real regression fails twice and noise does not.
On identical mesh code best runs were 0.80 apart but the pairs' median 0.99; a head 25%
slower is below on both (test_gate.py holds both cases). The rule catches a large
regression, not a small one: every sample goes to the summary, for a reviewer to read a drift.

  gate.py --base DIR --head DIR [--runs 5] [--threshold 0.15]

The instruction-count gate (crates/cluster/benches/gate.rs) is the precise one; this one catches
what it cannot see: syscalls, fsync, threads, the network.

DIR holds: leader0-node, leader0-bench (crates/bench), throughput (crates/storage/examples/throughput.rs),
and go-sdk.test (clients/go's tests, `go test -c`).
"""
import argparse
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time


HEAD = None  # the head's directory (main sets it): the bench of a base that has none


def run(cmd, timeout, d):
    """Runs a bench step; on a timeout says what it got to (its output so far, and the files of
    its directory `d` with their sizes): a stalled runner's disk from a hang in the code."""
    try:
        return subprocess.run(cmd, check=True, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired as e:
        said = lambda b: (b.decode(errors="replace") if isinstance(b, bytes) else b or "")[-4000:]
        files = [f"{os.path.relpath(os.path.join(r, f), d)} {os.path.getsize(os.path.join(r, f))}"
                 for r, _, fs in os.walk(d) for f in fs]
        raise RuntimeError(f"{cmd[0]} timed out after {timeout} s\nstdout:\n{said(e.stdout)}\n"
                           f"stderr:\n{said(e.stderr)}\nfiles in {d}:\n" + "\n".join(files[:200])) from None


def storage(bindir, work):
    d = tempfile.mkdtemp(dir=work)
    try:
        out = run([f"{bindir}/throughput", d, "4", "27000", "5"], 120, d)
        return json.loads(out.stdout.strip().splitlines()[-1])["mb_per_s"]
    finally:
        shutil.rmtree(d, ignore_errors=True)


def storage_rolls(bindir, work):
    """The slowest deferred fsync of a write-caching log of small records across 4 segment rolls
    (`throughput <dir> rolls`, ms): each roll seals ~38 MB of index, which written whole and then
    fsynced held the log's fsyncs behind it (176-195 ms against 31-35 paced, on a 125 MB/s
    disk; a few ms apart on a fast one)."""
    d = tempfile.mkdtemp(dir=work)
    try:
        out = run([f"{bindir}/throughput", d, "rolls", "8"], 120, d)
        return json.loads(out.stdout.strip().splitlines()[-1])["flush_ms_max"]
    finally:
        shutil.rmtree(d, ignore_errors=True)


def has_rolls(bindir, work):
    """Whether `bindir`'s throughput example has the `rolls` mode (a merge base from before it
    reads `rolls` as its producers and fails)."""
    d = tempfile.mkdtemp(dir=work)
    try:
        return subprocess.run([f"{bindir}/throughput", d, "rolls", "0"], capture_output=True).returncode == 0
    finally:
        shutil.rmtree(d, ignore_errors=True)


def wait_port(port, timeout=120):
    end = time.time() + timeout
    while time.time() < end:
        try:
            socket.create_connection(("127.0.0.1", port), timeout=1).close()
            return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"port {port} not ready")


def mesh(bindir, work, port, flush_ms=0, producers=6, single=False, bench=None, burst=0, follow=0, runtime=(),
         batch=0, catchup=False, latency=False):
    """A 3-node mesh's acked msg/s at 2 copies. `flush_ms` > 0: write caching (`flush_delay_ms`),
    acked once written on 2 nodes, the fsync deferred: the peer link's rate, not the disk's, is
    what it measures (one ReplicateMany frame out per peer cost it 12% once, which durable mode
    did not show). Also the nodes' CPU per message: the rate here has CPU to spare. `single`:
    one record a batch from the SDK's producer, its window of batches in flight (an unbatched
    profile: a window of 8 held a writer log to 8 records a round trip).
    `burst`: with `single`, bursts of that many flushes, each burst synced (a feed handler with
    no linger). `batch`: records a batch from the bench's own writers, one batch in flight each
    (no SDK, so no coalescing: every batch is one on the wire). `follow`: one record a batch from the bench's own writers (no SDK to merge them)
    over that many streams, and one feed of them all (`--follow`: the SDKs' Follow). `bench`: the
    directory of the leader0-bench to drive it with (default `bindir`'s).
    The nodes run the runtime `serve` gives by default (`current-thread`), as operators run them;
    `runtime`: other `serve` flags (`--runtime multi-thread`). Before, `--threads 1` here ran
    every row on the multi-thread scheduler with one worker: a runtime no default gives.
    `catchup`: a backlog of 3 streams written first (5 s of batches of 100), then 10 live feeds of
    them with a reader replaying them from their start and a slow feed beside them. `latency`:
    the bench's writers report their acks' p50 and p99 (`ack_p50_us`, `ack_p99_us`)."""
    d = tempfile.mkdtemp(dir=work)
    procs = []
    bench = bench or bindir
    if not os.path.exists(f"{bench}/leader0-bench"):  # a merge base from before the bench: the head's
        bench = HEAD
    try:
        subprocess.run([f"{bindir}/leader0-node", "init", "--nodes", "3", "--dir", d, "--base-port", str(port),
                        "--segment-mb", "64"], check=True, capture_output=True, timeout=60)
        for i in range(3):
            path = f"{d}/node-{i}.json"
            cfg = json.load(open(path))
            cfg["flush_delay_ms"] = flush_ms
            json.dump(cfg, open(path, "w"))
        for i in range(3):
            log = open(f"{d}/n{i}.log", "w")
            procs.append(subprocess.Popen([f"{bindir}/leader0-node", "serve", "--config", f"{d}/node-{i}.json", *runtime],
                                          stdout=subprocess.DEVNULL, stderr=log))
        for i in range(3):
            wait_port(port + i)
        out = f"{d}/r.jsonl"
        cpu0 = sum(cpu_secs(p.pid) for p in procs)
        extra = ["--batch", "1", "--pipelined"] if single else []
        extra += ["--burst", str(burst)] if burst else []
        extra += ["--batch", str(batch)] if batch else []
        extra += ["--latency"] if latency else []
        extra += ["--batch", "1", "--topics", str(follow), "--subscribers", "1", "--follow"] if follow else []
        if catchup:
            run([f"{bench}/leader0-bench", "mesh", "--cluster", f"{d}/cluster.json", "--copies", "2",
                 "--producers", "64", "--batch", "100", "--duration", "5", "--warmup", "0", "--topics", "3",
                 "--json", f"{d}/backlog.jsonl"], 120, d)
            extra += ["--batch", "20", "--rate", "500", "--topics", "3", "--subscribers", "10", "--follow",
                      "--catchup", "1", "--slow-subscribers", "1"]
        run([f"{bench}/leader0-bench", "mesh", "--cluster", f"{d}/cluster.json", "--copies", "2", "--producers", str(producers),
             "--duration", "6", "--warmup", "1", "--json", out] + extra, 180, d)
        r = json.loads(open(out).read().strip().splitlines()[-1])
        # the nodes' CPU over the bench's 1 s warmup and 6 s run, per message acked in the run's
        # rate: the same bias on both sides
        r["node_cpu_us_per_msg"] = (sum(cpu_secs(p.pid) for p in procs) - cpu0) * 1e6 / max(r["msgs_per_sec"] * 7, 1)
        return r
    finally:
        for p in procs:
            p.send_signal(signal.SIGKILL)
            p.wait()
        shutil.rmtree(d, ignore_errors=True)


def owned(bindir, work, port, bench=None, producers=12, takeovers=5):
    """An owned stream's healthy appends through owners on 3 nodes, and cold takeovers (ms):
    the owners' `Control::Own` path (`LocalNode::owned_control`), each stream's owner on its
    preferred node. `bench` is the head's driver when the base has no owned target; the nodes
    run `bindir`'s always."""
    d = tempfile.mkdtemp(dir=work)
    procs = []
    bench = bench or bindir
    try:
        subprocess.run([f"{bindir}/leader0-node", "init", "--nodes", "3", "--dir", d, "--base-port", str(port),
                        "--segment-mb", "64"], check=True, capture_output=True, timeout=60)
        for i in range(3):
            log = open(f"{d}/n{i}.log", "w")
            procs.append(subprocess.Popen([f"{bindir}/leader0-node", "serve", "--config", f"{d}/node-{i}.json"],
                                          stdout=subprocess.DEVNULL, stderr=log))
        for i in range(3):
            wait_port(port + i)
        out = f"{d}/r.jsonl"
        run([f"{bench}/leader0-bench", "owned", "--cluster", f"{d}/cluster.json", "--producers", str(producers),
             "--batch", "100", "--duration", "6", "--warmup", "1", "--takeovers", str(takeovers),
             "--json", out], 180, d)
        return json.loads(open(out).read().strip().splitlines()[-1])
    finally:
        for p in procs:
            p.send_signal(signal.SIGKILL)
            p.wait()
        shutil.rmtree(d, ignore_errors=True)


def owned_row(b, bench, work, k):
    """One owned-row call: the nodes of `b`, the driver `bench` (base's, or the head's when
    the base predates the owned target)."""
    return owned(b, work, 18000 + 10 * k, bench=bench)


def single_stream(bindir, work, port, bench):
    """One owned stream against one plain stream at the same shape: one producer on one stream,
    batches of 100, one append in flight (an owner has one per stream; the plain writer is the
    bench's own, not the SDK's window), 3 nodes, 2 copies, fsync before the ack. Unthrottled: a
    rate below capacity is what such a run measures, not the path. With one append in flight
    nothing queues behind it, so the same run's ack p99 is the path's tail. (owned msg/s, owned
    ack p99 us, plain msg/s, plain ack p99 us)."""
    ro = owned(bindir, work, port, bench=bench, producers=1, takeovers=1)
    rm = mesh(bindir, work, port + 5, producers=1, batch=100, latency=True, bench=bench)
    return ro["msgs_per_sec"], ro["ack_p99_us"], rm["msgs_per_sec"], rm["ack_p99_us"]


def many_streams(bindir, work, port, bench):
    """The ack p99 (ms, from when an append was due) of 2,000 appends a second to 160,000 streams on
    one node that keeps about 43,000 of them in RAM (`hot_streams_bytes`), 1% to any of them: it
    evicts, wakes and checkpoints throughout, and what those hold the store for is in the tail
    (docs/proposals/500k-streams.md, PR 1). Write caching, so that no fsync is: with one before
    each ack, or with a quarter of the streams, a node that swept each eviction twice was within
    the noise. `bench`: the driver's directory."""
    d = tempfile.mkdtemp(dir=work)
    node = None
    try:
        subprocess.run([f"{bindir}/leader0-node", "init", "--nodes", "1", "--dir", d, "--base-port", str(port),
                        "--segment-mb", "64"], check=True, capture_output=True, timeout=60)
        cfg = json.load(open(f"{d}/node-0.json"))
        cfg |= {"hot_streams_bytes": 64 << 20, "flush_delay_ms": 100}
        json.dump(cfg, open(f"{d}/node-0.json", "w"))
        node = subprocess.Popen([f"{bindir}/leader0-node", "serve", "--config", f"{d}/node-0.json"],
                                stdout=subprocess.DEVNULL, stderr=open(f"{d}/n0.log", "w"))
        wait_port(port)
        out = f"{d}/r.jsonl"
        run([f"{bench}/leader0-bench", "streams", "--cluster", f"{d}/cluster.json", "--copies", "1", "--size", "200",
             "--streams", "160000", "--active", "16000", "--rate", "2000", "--duration", "6", "--json", out], 120, d)
        return json.loads(open(out).read().strip().splitlines()[-1])["ack"]["p99_ms"]
    finally:
        if node:
            node.send_signal(signal.SIGKILL)
            node.wait()
        shutil.rmtree(d, ignore_errors=True)


def pipelines(bindir, flag="--pipelined"):
    """Whether `bindir`'s leader0-bench has `flag` (`--pipelined`: drives the SDK's producer;
    `--burst`): a merge base from before it has none, and its runs that need it take the head's
    bench (comparing the nodes alone)."""
    if not os.path.exists(f"{bindir}/leader0-bench"):
        return False
    out = subprocess.run([f"{bindir}/leader0-bench", "--help"], capture_output=True, text=True).stdout
    return flag in out


def go_mb_per_s(out):
    """The best MB/s of a `go-sdk.test` run's BenchmarkProducerAndSubscriberPath lines, or None
    when it ran none (a merge base from before the benchmark)."""
    rates = [float(m) for m in re.findall(r"^BenchmarkProducerAndSubscriberPath\S*\s.*?([\d.]+) MB/s", out, re.M)]
    return max(rates) if rates else None


def go_sdk(bindir, work):
    """The Go SDK's CPU path, MB/s: a full batch of market-data events buffered,
    encoded, framed, written and parsed (slices grown by doubling took 21% of a
    saturated producer's CPU). The best of 3 one-second runs: a CPU-bound loop's noise is the GC's."""
    out = run([f"{bindir}/go-sdk.test", "-test.run=^$", "-test.bench=^BenchmarkProducerAndSubscriberPath$",
               "-test.benchtime=1s", "-test.count=3"], 120, work).stdout
    return go_mb_per_s(out)


def cpu_secs(pid):
    """A process's user and system CPU so far, in seconds (`/proc/<pid>/stat` fields 14-15)."""
    f = open(f"/proc/{pid}/stat").read().rsplit(")", 1)[1].split()
    return (int(f[11]) + int(f[12])) / os.sysconf("SC_CLK_TCK")


def median(xs):
    s = sorted(xs)
    n = len(s)
    return (s[n // 2] + s[(n - 1) // 2]) / 2


def verdict(base, head, threshold, lower=False):
    """(ok, head/base of the best runs, median of head/base pair by pair); `lower`: a metric
    where less is better (a stall), judged on its reciprocal by the same rule."""
    if lower:
        # (the floor only keeps a 0 from dividing)
        base, head = [1 / max(x, 0.001) for x in base], [1 / max(x, 0.001) for x in head]
    best = max(head) / max(base) if max(base) else 0
    pairs = median([h / b if b else 0 for b, h in zip(base, head)])
    return best >= 1 - threshold or pairs >= 1 - threshold, best, pairs


def samples(xs):
    return ", ".join(map(num, xs))


def num(x):
    """A sample as the table shows it: a rate to one decimal, a few microseconds to three."""
    return f"{x:,.3f}" if abs(x) < 10 else f"{x:,.1f}"


def shard(groups, spec):
    """The rows of shard `k/n` (0-based), every n-th: all n together are every row once."""
    try:
        k, n = map(int, spec.split("/"))
    except ValueError:
        sys.exit(f"--shard {spec}: want k/n")
    if not 0 <= k < n <= len(groups):
        sys.exit(f"--shard {spec}: want 0 <= k < n <= {len(groups)}")
    return groups[k::n]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", required=True)
    ap.add_argument("--head", required=True)
    ap.add_argument("--runs", type=int, default=5)
    ap.add_argument("--threshold", type=float, default=0.15)
    ap.add_argument("--shard", default="0/1", help="k/n: every n-th row, from the k-th")
    a = ap.parse_args()
    global HEAD
    HEAD = a.head
    work = tempfile.mkdtemp(prefix="perf-gate-")
    single_bench = {d: (d if pipelines(d) else a.head) for d in (a.base, a.head)}
    if single_bench[a.base] != a.base:
        print("the base's leader0-bench has no --pipelined: its single-record runs use the head's", flush=True)
    burst_bench = {d: (d if pipelines(d, "--burst") else a.head) for d in (a.base, a.head)}
    if burst_bench[a.base] != a.base:
        print("the base's leader0-bench has no --burst: its burst runs use the head's", flush=True)
    follow_bench = {d: (d if pipelines(d, "--follow") else a.head) for d in (a.base, a.head)}
    catchup_bench = {d: (d if pipelines(d, "--catchup") else a.head) for d in (a.base, a.head)}
    if catchup_bench[a.base] != a.base:
        print("the base's leader0-bench has no --catchup: its catch-up runs use the head's", flush=True)
    owned_bench = {d: (d if pipelines(d, "--takeovers") else a.head) for d in (a.base, a.head)}
    if owned_bench[a.base] != a.base:
        print("the base's leader0-bench has no owned target: its runs use the head's", flush=True)
    latency_bench = {d: (d if pipelines(d, "--latency") else a.head) for d in (a.base, a.head)}
    if latency_bench[a.base] != a.base:
        print("the base's leader0-bench has no --latency: its single-stream runs use the head's", flush=True)
    streams_bench = {d: (d if pipelines(d, "--steps") else a.head) for d in (a.base, a.head)}
    if streams_bench[a.base] != a.base:
        print("the base's leader0-bench has no streams target: its many-streams runs use the head's", flush=True)
    if follow_bench[a.base] != a.base:
        print("the base's leader0-bench has no --follow: its follow runs use the head's", flush=True)
    # (a merge base whose Go SDK has no benchmark, or no test binary: its row is the head's)
    has_go = lambda d: os.path.exists(f"{d}/go-sdk.test") and go_sdk(d, work) is not None
    go_dir = {d: (d if has_go(d) else a.head) for d in (a.base, a.head)}
    if go_dir[a.base] != a.base:
        print("the base's Go SDK has no BenchmarkProducerAndSubscriberPath: its row compares the head with itself", flush=True)
    rolls_dir = {d: (d if has_rolls(d, work) else a.head) for d in (a.base, a.head)}
    if rolls_dir[a.base] != a.base:
        print("the base's throughput has no rolls mode: its row compares the head with itself", flush=True)
    def single(b, k, producers):
        return (mesh(b, work, 18000 + 10 * k, flush_ms=100, producers=producers, single=True,
                     bench=single_bench[b])["msgs_per_sec"],)
    def wc(b, k):
        r = mesh(b, work, 18000 + 10 * k, flush_ms=100, producers=128)
        return r["msgs_per_sec"], max(r["producer_max_stall_ms"]), r["node_cpu_us_per_msg"]
    # a run's values, and each one's row: (name, threshold, whether less is better)
    groups = [
        (lambda b, k: (storage(b, work),), [("storage group-commit MB/s (4 producers, 27 KB)", a.threshold, False)]),
        # a segment roll's index write against the log's deferred fsyncs: one slow fsync is one
        # event, noisy as the stall row below is, so it fails at twice worse
        (lambda b, k: (storage_rolls(rolls_dir[b], work),),
         [("storage write-caching slowest deferred fsync ms across rolls (lower is better)", 0.5, True)]),
        (lambda b, k: (mesh(b, work, 18000 + 10 * k)["msgs_per_sec"],),
         [("mesh durable-2 msg/s (3 nodes, 6 producers)", a.threshold, False)]),
        # write caching: the peer link's rate, not the disk's (durable mode alone missed a
        # regression of it); 128 producers keep many replicates waiting per peer. And the same
        # run's worst producer's longest wait for an ack: a roll that zero-filled its segment on
        # the WAL thread held every node's acks 1.3-2.2 s and the rate only ~10% (. One
        # run's stall is one event, noisier than a rate: it fails at twice worse
        (wc, [("mesh write-caching-2 msg/s (3 nodes, flush_delay_ms 100, 128 producers)", a.threshold, False),
              ("mesh write-caching-2 worst ack stall ms (lower is better)", 0.5, True),
              # the nodes have CPU to spare in this run, so a node that costs more CPU per message
              # does not move the rate (once its allocator's page faults took 22% of a node's
              # CPU and a node-bound bench/compare acked 9% fewer records/s; here 250 ms against
              # its 0 was 0.79-0.91 pair by pair, 0.874 best and 0.903 pairs; identical builds
              # 0.964 on both at their worst: fails at 8% worse, test_gate.py holds both)
              ("mesh write-caching-2 node CPU us/msg (lower is better)", 0.08, True)]),
        # the same on `--runtime multi-thread` (all cores), the option an operator sets for peak
        # throughput: it must not become a trap (multi-thread runs
        # lost to current-thread under small batches)
        (lambda b, k: (mesh(b, work, 18000 + 10 * k, flush_ms=100, producers=128,
                            runtime=("--runtime", "multi-thread"))["msgs_per_sec"],),
         [("mesh write-caching-2 msg/s, --runtime multi-thread (128 producers)", a.threshold, False)]),
        # one record a batch through the SDK's window, as a feed handler sends each message as it
        # comes: one writer log alone (its window over the round trip), and 16 of them (the nodes'
        # cost of a batch)
        (lambda b, k: single(b, k, 1), [("mesh write-caching-2 single-record msg/s (1 producer)", a.threshold, False)]),
        (lambda b, k: single(b, k, 16), [("mesh write-caching-2 single-record msg/s (16 producers)", a.threshold, False)]),
        # a feed handler's bursts with no linger: 1,000 single-record flushes, then a sync. The SDK
        # merges what a flush is given while any of its appends is unanswered; without that a
        # window of 128 sent each as a batch of its own and saturated the nodes (saturation 684k -> 54k
        # msg/s, live replay p99 18 -> 76 ms)
        (lambda b, k: (mesh(b, work, 18000 + 10 * k, flush_ms=100, producers=16, single=True, burst=1000,
                            bench=burst_bench[b])["msgs_per_sec"],),
         [("mesh write-caching-2 burst msg/s (16 producers, bursts of 1,000 single-record flushes)", a.threshold, False)]),
        # the nodes' CPU per batch of one record, each its own batch on the wire (the bench's
        # writers, no SDK to merge them): a feed handler's unbatched appends as an SDK without
        # coalescing sent them, 20 us of a node's runtime thread each .
        # A watch made and woken for every batch, which no duplicate waited on, was 4-7% of it.
        # Identical builds were 10% apart here (the bench's 128 writers share the runner's
        # cores), so it fails at 15% worse: a large per-batch regression, not that one
        (lambda b, k: (mesh(b, work, 18000 + 10 * k, flush_ms=100, producers=128, batch=1)["node_cpu_us_per_msg"],),
         [("mesh write-caching-2 node CPU us/batch (128 producers, one record a batch; lower is better)", a.threshold, True)]),
        # a Follow (one feed of several streams) under a flood of one-record batches, each its own
        # batch on the wire: what it delivers, and how late. A Follow once
        # delivered 10k msg/s of 54k acked when its SDK sent such batches; now it delivers all of them. A feed that falls behind delivers less and later. Its p99, one
        # run's tail, is noisier than a rate: it fails at twice worse
        (lambda b, k: (lambda r: (r["sub_msgs_per_sec_each"], r["e2e_us_p99"] / 1000))(
            mesh(b, work, 18000 + 10 * k, flush_ms=100, producers=128, follow=3, bench=follow_bench[b])),
         [("mesh write-caching-2 follow delivered msg/s (128 producers, one record a batch, 3 streams)", a.threshold, False),
          ("mesh write-caching-2 follow e2e p99 ms (lower is better)", 0.5, True)]),
        # live feeds beside a reader replaying a backlog from its start, and a slow feed:
        # what the writers get acked, and how late the live feeds get it. A node that served the
        # replay on its runtime thread gave the live ones 51-59% of its rate and a p99 of 9-12 ms
        # (one node on 2 cores); read and encoded off it, 85-90% and 6-7 ms
        (lambda b, k: (lambda r: (r["msgs_per_sec"], r["e2e_us_p99"] / 1000))(
            mesh(b, work, 18000 + 10 * k, flush_ms=100, producers=32, catchup=True, bench=catchup_bench[b])),
         [("mesh write-caching-2 msg/s beside a reader catching up (32 producers, 10 live feeds)", a.threshold, False),
          ("mesh write-caching-2 live feed e2e p99 ms beside a reader catching up (lower is better)", 0.5, True)]),
        # an owned stream's healthy appends through an owner (mutation of Control::Own: its
        # copy, mark, checkpoint and batch) and the latency of a cold takeover (promise, sync,
        # own). The owner runs on a node and each append is a majority's durable copy.
        (lambda b, k: (lambda r: (r["msgs_per_sec"], r["takeover_ms"]))(
            owned_row(b, owned_bench[b], work, k)),
         [("owned healthy append msg/s (3 nodes, 12 owners, batches of 100)", a.threshold, False),
          ("owned cold takeover ms (lower is better)", 0.5, True)]),
        # one owned stream against one plain stream at the same shape (one producer, batches of
        # 100, one append in flight, durable at 2 copies), unthrottled: each path's own rate and
        # ack tail. At a fixed offered rate below capacity (10k msg/s) every run's msg/s was the
        # offered 10,016.7, a row that cannot fail. The p99 is one run's tail, noisier than a
        # rate: it fails at twice worse
        (lambda b, k: single_stream(b, work, 18000 + 10 * k, latency_bench[b]),
         [("owned single-stream msg/s (3 nodes, 1 owner, batches of 100)", a.threshold, False),
          ("owned single-stream ack p99 us (lower is better)", 0.5, True),
          ("plain single-stream msg/s (3 nodes, 1 writer, batches of 100, durable-2)", a.threshold, False),
          ("plain single-stream ack p99 us (lower is better)", 0.5, True)]),
        # more streams than fit in RAM: what an eviction, a wake and a checkpoint hold up. It fails
        # at a third worse: an eviction that swept its streams twice was 1.5 times (test_gate.py)
        (lambda b, k: (many_streams(b, work, 18000 + 10 * k, streams_bench[b]),),
         [("many streams write-caching ack p99 ms (1 node, 160,000 streams, 43,000 in RAM; lower is better)", 0.25, True)]),
        # the Go SDK's producer and subscriber CPU path, which the Rust leader0-bench above never runs
        (lambda b, k: (go_sdk(go_dir[b], work),), [("Go SDK batch path MB/s (4,096 events of 200 B)", a.threshold, False)]),
    ]
    rows, failed, k = [], False, 0
    for fn, names in shard(groups, a.shard):
        base, head = [[] for _ in names], [[] for _ in names]
        for confirm in (False, True):  # the second round confirms a regression
            for _ in range(a.runs):
                for side, acc, d in (("base", base, a.base), ("head", head, a.head)):
                    k += 1
                    for (name, _, _), xs, v in zip(names, acc, fn(d, k)):
                        xs.append(v)
                        print(f"{name} [{side}]: {num(v)}", flush=True)
            judged = [verdict(b, h, t, lower) for (_, t, lower), b, h in zip(names, base, head)]
            if all(ok for ok, _, _ in judged) or confirm:
                break
            for (name, _, _), (ok, best, pairs) in zip(names, judged):
                if not ok:
                    print(f"{name}: below on both (best {best:.3f}, pairs {pairs:.3f}), confirming", flush=True)
        for (name, _, lower), b, h, (ok, best, pairs) in zip(names, base, head, judged):
            failed |= not ok
            top = min if lower else max
            rows.append(f"| {name} | {num(top(b))} | {num(top(h))} | {best:.3f} | {pairs:.3f} | {'ok' if ok else 'REGRESSED'} "
                        f"| {num(median(b))} | {num(median(h))} | {samples(b)} | {samples(h)} |")
    table = "\n".join(["| metric | base (best) | head (best) | head/base | pairs (median) | | base (median) | head (median) "
                       "| base (all runs) | head (all runs) |", "|---|---:|---:|---:|---:|---|---:|---:|---|---|"] + rows)
    print(table)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as f:
            f.write(f"### Wall-clock perf gate (threshold {a.threshold:.0%})\n\n{table}\n")
    shutil.rmtree(work, ignore_errors=True)
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
