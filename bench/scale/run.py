#!/usr/bin/env python3
"""What docs/proposals/500k-streams.md defines a node of 500,000 streams by, measured on one node
or three on this machine: the table of its definition, each row beside its target.

  bench/scale/run.py --nodes 1 [--bin target/release] [--streams 500000]
  bench/scale/run.py test    # the verdict's own check

A row fails past its limit, not its target: the limit is the target with room for a shared
runner where the target is met, and what a node does today where it is not (the pull request that
the plan has for it lowers it). `scale.yml` runs both sizes, by hand.

BIN holds leader0-node and leader0-bench (cargo build --release -p leader0-cluster -p leader0-bench).
"""
import argparse
import http.client
import json
import math
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "../perf-gate"))
import gate  # noqa: E402

PORT = 17900
# name: (target, limit) on one node, and on three. The target is the plan's; the limit only guards
# against a regression, on a shared runner. A time's limit has room for a runner twice as
# slow; the plan's pull requests that lower a limit over its target are after it
ROWS = {
    "ack p99 ms, no feeds or positions": ((25, 450), (50, 1000)),  # 4, 5, 17
    "memory MiB, no feeds": ((1229, 1300), (1229, 1300)),
    "ack p50 ms": ((5, 15), (5, 200)),  # 4, 5, 17
    "ack p99 ms": ((25, 600), (50, 3000)),  # 4, 5, 10, 11, 17
    "appends offered, less those acked, a second": ((50, 250), (50, 500)),
    "memory MiB, a feed on each active stream": ((2560, 4500), (2560, 3000)),  # 8
    "longest hold of the store's lock ms": ((20, 1000), (20, 1000)),  # 4, 5, 6
    "retention pass s, the mean": ((1, 3), (1, 3)),
    "/metrics s": ((0.1, 4), (0.1, 4)),  # 10
    "/metrics series": ((400, 400), (400, 400)),
    "start after a kill s": ((10, 20), (10, 20)),
    "a replaced node s": (None, (600, 900)),
}


def verdict(rows):
    """The table's lines, and whether every row is within its limit. A row: name, value, target,
    limit."""
    said = lambda v, target, limit: "ok" if v <= target else "over its target" if v <= limit else "FAILED"
    lines = [f"| {n} | {v:,.1f} | {t:,} | {lim:,} | {said(v, t, lim)} |" for n, v, t, lim in rows]
    head = ["| | measured | target | limit | |", "|---|---:|---:|---:|---|"]
    return head + lines, all(v <= lim for _, v, _, lim in rows)


def test():
    lines, ok = verdict([("a", 1.0, 2, 4), ("b", 3.0, 2, 4)])
    assert ok and lines[2].endswith("| ok |") and lines[3].endswith("| over its target |"), lines
    lines, ok = verdict([("a", 1.0, 2, 4), ("b", 4.1, 2, 4)])
    assert not ok and lines[3].endswith("| FAILED |"), lines
    m = lambda s, n: {"leader0_retention_seconds_sum": s, "leader0_retention_seconds_count": n}
    assert mean_pass(m(1, 2), m(4, 4)) == 1.5
    assert not verdict([("a pass", mean_pass(m(1, 2), m(1, 2)), 1, 3)])[1], "no pass that ended is no pass in time"
    of = lambda lock, by, s: {f'leader0_lock_hold_max_seconds{{lock="{lock}",caller="{by}"}}': s}
    m = of("store", "a.rs:1", 0.1) | of("store", "b.rs:2", 0.25) | of("dedup", "c.rs:3", 9.0)
    assert longest_hold(m) == (250.0, "b.rs:2"), longest_hold(m)
    assert longest_hold({}) == (0.0, ""), "none of a millisecond"
    assert all(t <= lim for sizes in ROWS.values() for t, lim in filter(None, sizes))
    print("scale verdict: ok")


class Cluster:
    def __init__(self, bindir, n, work):
        self.bin, self.n, self.dir = os.path.abspath(bindir), n, work
        subprocess.run([f"{self.bin}/leader0-node", "init", "--nodes", str(n), "--dir", work, "--base-port", str(PORT),
                        "--segment-mb", "256"], check=True, capture_output=True, timeout=60)
        for i in range(n):
            path = f"{work}/node-{i}.json"
            cfg = json.load(open(path))
            cfg |= {"target_copies": n, "listen_metrics": f"127.0.0.1:{PORT + 10 + i}",
                    "streams": {"many/*": {"retention_ms": 7 * 86_400_000}}}
            json.dump(cfg, open(path, "w"))
        self.data = [json.load(open(f"{work}/node-{i}.json"))["data_dir"] for i in range(n)]
        self.procs = [None] * n

    def start(self, i):
        """Starts node `i`: the seconds until it serves."""
        t = time.time()
        self.procs[i] = subprocess.Popen([f"{self.bin}/leader0-node", "serve", "--config", f"{self.dir}/node-{i}.json"],
                                         stdout=subprocess.DEVNULL, stderr=open(f"{self.dir}/n{i}.log", "a"))
        while time.time() - t < 600:
            if self.procs[i].poll() is not None:
                raise RuntimeError(f"node {i} exited ({self.procs[i].returncode}) as it started")
            try:
                gate.wait_port(PORT + i, 1)
                return time.time() - t
            except RuntimeError:
                pass
        raise RuntimeError(f"node {i} does not serve after 600 s")

    def stop(self):
        for p in filter(None, self.procs):
            p.kill()
            p.wait()

    def kill(self, i):
        self.procs[i].send_signal(signal.SIGKILL)
        self.procs[i].wait()

    def metrics(self, i):
        """Node `i`'s metrics by name and labels, and the seconds it took to say them."""
        t = time.time()
        text = urllib.request.urlopen(f"http://127.0.0.1:{PORT + 10 + i}/metrics", timeout=60).read().decode()
        took = time.time() - t
        return {k: float(v) for k, v in (ln.rsplit(" ", 1) for ln in text.splitlines() if ln[:1] not in ("", "#"))}, took

    def streams(self, i):
        m, _ = self.metrics(i)
        return m["leader0_streams_hot"] + m["leader0_streams_dormant"]

    def anon_mib(self):
        """The most anonymous memory a node has now."""
        of = lambda p: next(int(ln.split()[1]) for ln in open(f"/proc/{p.pid}/status") if ln.startswith("RssAnon"))
        return max(of(p) for p in self.procs) / 1024

    def bench(self, steps, *args):
        out = subprocess.run([f"{self.bin}/leader0-bench", "streams", "--cluster", f"{self.dir}/cluster.json",
                              "--copies", str(self.n), "--size", "200", "--steps", steps, *map(str, args)],
                             check=True, stdout=subprocess.PIPE, text=True, timeout=1200).stdout
        print(out, end="", flush=True)
        return json.loads(out.strip().splitlines()[-1])


def mean_pass(before, after):
    """The mean retention pass between two scrapes; infinite if none ended."""
    s, n = (after[f"leader0_retention_seconds_{k}"] - before[f"leader0_retention_seconds_{k}"] for k in ("sum", "count"))
    return s / n if n else math.inf


def longest_hold(m):
    """The longest hold of the store's lock since the scrape before `m`, in ms, and whose."""
    of = 'leader0_lock_hold_max_seconds{lock="store",caller="'
    return max(((v * 1000, k[len(of):-2]) for k, v in m.items() if k.startswith(of)), default=(0.0, ""))


def mix(c, streams, feeds, secs):
    """The definition's load, scraped every 5 s: its report, with the worst scrape, the longest mean
    retention pass of a node, the longest hold of its store's lock and the most memory. What was not
    measured is infinite, and fails."""
    seen, stop, failed = {"scrape_s": 0.0, "series": 0, "anon_mib": 0.0}, threading.Event(), []
    before, hold = [c.metrics(i)[0] for i in range(c.n)], (0.0, "")
    assert all('leader0_lock_wait_seconds_count{lock="store"}' in m for m in before), "no metric of the store's lock"

    def watch():
        nonlocal hold
        while not stop.wait(5):
            for i in range(c.n):
                try:
                    m, took = c.metrics(i)
                except (OSError, http.client.HTTPException) as e:  # (a node closes a scrape after 5 s)
                    failed.append(f"node {i}: {e!r}")
                    continue
                hold = max(hold, longest_hold(m))
                seen["scrape_s"], seen["series"] = max(seen["scrape_s"], took), max(seen["series"], len(m))
            seen["anon_mib"] = max(seen["anon_mib"], c.anon_mib())
    t = threading.Thread(target=watch)
    t.start()
    try:
        r = c.bench("mix", "--streams", streams, "--active", streams // 10, "--rate", streams // 100, "--cold", 1,
                    "--subscribers", feeds, "--duration", secs, "--warmup", 5)
    finally:
        stop.set()
        t.join()
    if failed:
        print(f"{len(failed)} scrapes failed, the first of {failed[0]}", file=sys.stderr)
        # (it took the holds it read, which no other says)
        seen["scrape_s"], hold = math.inf, (math.inf, "a scrape that failed")
    after = [c.metrics(i)[0] for i in range(c.n)]
    seen["pass_s"] = max(mean_pass(b, a) for b, a in zip(before, after))
    seen = {k: v or math.inf for k, v in seen.items()}
    seen["hold_ms"], seen["held_by"] = max([hold, *map(longest_hold, after)])
    print(json.dumps(seen), flush=True)
    return r | seen


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--nodes", type=int, choices=(1, 3), required=True)
    ap.add_argument("--bin", default="target/release")
    ap.add_argument("--streams", type=int, default=500_000)
    ap.add_argument("--secs", type=int, default=30)
    a = ap.parse_args()
    n, work, got = a.streams, tempfile.mkdtemp(prefix="scale-"), {}
    c = Cluster(a.bin, a.nodes, work)
    try:
        for i in range(a.nodes):
            c.start(i)
        c.bench("load", "--streams", n, "--in-flight", 1024)
        plain = mix(c, n, 0, a.secs)
        got["ack p99 ms, no feeds or positions"] = plain["ack"]["p99_ms"]
        got["memory MiB, no feeds"] = plain["anon_mib"]
        c.bench("positions", "--streams", n)
        full = mix(c, n, n // 10, a.secs)
        got["ack p50 ms"], got["ack p99 ms"] = full["ack"]["p50_ms"], full["ack"]["p99_ms"]
        got["appends offered, less those acked, a second"] = n // 100 - full["acked_per_s"]
        got["memory MiB, a feed on each active stream"] = full["anon_mib"]
        got["longest hold of the store's lock ms"] = full["hold_ms"]
        got["retention pass s, the mean"] = full["pass_s"]
        got["/metrics s"], got["/metrics series"] = full["scrape_s"], full["series"]
        c.kill(0)
        got["start after a kill s"] = c.start(0)
        c.bench("ends", "--streams", n)
        if a.nodes > 1:
            had = c.streams(1)
            c.kill(2)
            shutil.rmtree(c.data[2])
            t = time.time()
            c.start(2)
            while True:  # until it holds as many streams, and each to its end
                while c.streams(2) < had and time.time() - t < 1200:
                    time.sleep(1)
                got["a replaced node s"] = time.time() - t
                try:
                    c.bench("ends", "--streams", n)
                    break
                except subprocess.CalledProcessError:
                    if time.time() - t >= 1200:
                        raise
                    time.sleep(1)
    except BaseException:
        for i in range(a.nodes):
            if os.path.exists(f"{work}/n{i}.log"):
                print(f"node {i}'s log ends:\n" + "".join(open(f"{work}/n{i}.log").readlines()[-20:]), file=sys.stderr)
        raise
    finally:
        c.stop()
        shutil.rmtree(work, ignore_errors=True)
    rows = [(k, v, *ROWS[k][a.nodes > 1]) for k, v in got.items()]
    lines, ok = verdict(rows)
    table = f"### {n:,} streams on {a.nodes} node{'s' * (a.nodes > 1)}\n\n" + "\n".join(lines) + "\n"
    print(table)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as f:
            f.write(table)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    test() if sys.argv[1:] == ["test"] else main()
