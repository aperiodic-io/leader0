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

It runs the built binaries, so it sees syscalls, fsync, threads and the network.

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


def mesh(bindir, work, port, producers=6, bench=None, batch=0, latency=False):
    """A 3-node cluster's acked msg/s at 2 copies. `batch`: records a batch from the bench's own
    writers, one batch in flight each. `bench`: the directory of the leader0-bench to drive it with
    (default `bindir`'s). `latency`: the bench's writers report their acks' p50 and p99
    (`ack_p50_us`, `ack_p99_us`)."""
    d = tempfile.mkdtemp(dir=work)
    procs = []
    bench = bench or bindir
    if not os.path.exists(f"{bench}/leader0-bench"):  # a merge base from before the bench: the head's
        bench = HEAD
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
        extra = ["--batch", str(batch)] if batch else []
        extra += ["--latency"] if latency else []
        run([f"{bench}/leader0-bench", "mesh", "--cluster", f"{d}/cluster.json", "--copies", "2", "--producers", str(producers),
             "--duration", "6", "--warmup", "1", "--json", out] + extra, 180, d)
        return json.loads(open(out).read().strip().splitlines()[-1])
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
    owned_bench = {d: (d if pipelines(d, "--takeovers") else a.head) for d in (a.base, a.head)}
    if owned_bench[a.base] != a.base:
        print("the base's leader0-bench has no owned target: its runs use the head's", flush=True)
    latency_bench = {d: (d if pipelines(d, "--latency") else a.head) for d in (a.base, a.head)}
    if latency_bench[a.base] != a.base:
        print("the base's leader0-bench has no --latency: its single-stream runs use the head's", flush=True)
    # (a merge base whose Go SDK has no benchmark, or no test binary: its row is the head's)
    has_go = lambda d: os.path.exists(f"{d}/go-sdk.test") and go_sdk(d, work) is not None
    go_dir = {d: (d if has_go(d) else a.head) for d in (a.base, a.head)}
    if go_dir[a.base] != a.base:
        print("the base's Go SDK has no BenchmarkProducerAndSubscriberPath: its row compares the head with itself", flush=True)
    rolls_dir = {d: (d if has_rolls(d, work) else a.head) for d in (a.base, a.head)}
    if rolls_dir[a.base] != a.base:
        print("the base's throughput has no rolls mode: its row compares the head with itself", flush=True)
    # a run's values, and each one's row: (name, threshold, whether less is better)
    groups = [
        (lambda b, k: (storage(b, work),), [("storage group-commit MB/s (4 producers, 27 KB)", a.threshold, False)]),
        # a segment roll's index write against the log's deferred fsyncs: one slow fsync is one
        # event, noisy as the stall row below is, so it fails at twice worse
        (lambda b, k: (storage_rolls(rolls_dir[b], work),),
         [("storage write-caching slowest deferred fsync ms across rolls (lower is better)", 0.5, True)]),
        (lambda b, k: (mesh(b, work, 18000 + 10 * k)["msgs_per_sec"],),
         [("mesh durable-2 msg/s (3 nodes, 6 producers)", a.threshold, False)]),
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
