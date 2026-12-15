"""Linux loopback repair and append comparison. Run separately against each release binary."""

import argparse
import json
import os
import pathlib
import re
import subprocess
import tempfile
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument("binary")
parser.add_argument("nodes", type=int, nargs="+", choices=(8, 16, 32))
parser.add_argument("--events", type=int, default=300)
parser.add_argument("--scheduled", action="store_true")
parser.add_argument("--old-binary", help="run odd-numbered nodes on the previous release")
args = parser.parse_args()
if args.events < 1:
    parser.error("--events must be positive")
binary = args.binary


def run(n, root):
    def cli(*args):
        return subprocess.check_output([binary, *map(str, args)], timeout=60, text=True)

    cli(
        "init",
        "--dir",
        root,
        "--nodes",
        n,
        "--base-port",
        27300,
        "--segment-mb",
        4,
        "--rpc-timeout-ms",
        5000,
    )

    def scrape(i):
        with urllib.request.urlopen(
            f"http://127.0.0.1:{27400 + i}/metrics", timeout=10
        ) as r:
            return {
                k: float(v)
                for line in r.read().decode().splitlines()
                if line.startswith(
                    (
                        'leader0_append_seconds_bucket{outcome="ok"',
                        "leader0_repair_pass_seconds_count ",
                        "leader0_peer_requests_total{",
                        "leader0_inventory_frontiers",
                    )
                )
                for k, v in [line.split()]
            }

    processes = []
    try:
        for i in range(n):
            p = root / f"node-{i}.json"
            config = json.loads(p.read_text())
            config.update(
                control=True,
                listen_metrics=f"127.0.0.1:{27400 + i}",
                repair_interval_ms=1000 if args.scheduled else 3600000,
            )
            p.write_text(json.dumps(config))
            processes.append(
                subprocess.Popen(
                    [args.old_binary if args.old_binary and i % 2 else binary,
                     "serve", "--config", p],
                    stdout=subprocess.DEVNULL,
                )
            )
        for _ in range(120):
            assert all(p.poll() is None for p in processes)
            try:
                for i in range(n):
                    scrape(i)
                break
            except OSError:
                time.sleep(0.25)
        else:
            raise TimeoutError()
        time.sleep(5)

        def command(kind, i, *args):
            return cli(kind, "--cluster", root / "cluster.json", "--node", i, *args)

        def repair(i):
            reply = json.loads(command("repair", i))
            assert not reply["errors"], reply

        def cpu():
            ticks = 0
            for p in processes:
                fields = pathlib.Path(f"/proc/{p.pid}/stat").read_text().rsplit(")", 1)[1].split()
                ticks += int(fields[11]) + int(fields[12])
            return ticks / os.sysconf("SC_CLK_TCK")

        def write(i):
            command(
                "demo", i, "--stream", f"sample-{i}", "--count", args.events, "--copies", 3
            )

        def snapshot():
            rows = list(map(scrape, range(n)))
            return {k: sum(row.get(k, 0) for row in rows) for k in rows[0]}

        with ThreadPoolExecutor(4) as pool:
            list(pool.map(repair, range(n)))
            before = snapshot()
            initial = cpu()
            start = time.monotonic()
            list(pool.map(write, range(n)))
            rate = n * args.events / (time.monotonic() - start)
            used = cpu()
            ingest = used - initial
            list(pool.map(repair, range(n)))
            used = cpu() - used
            after = snapshot()
            delta = {k: int(after[k] - before[k]) for k in before}
            buckets = sorted(
                (float(re.search(r'le="([^"]+)"', k)[1]), v)
                for k, v in delta.items() if "_bucket{" in k
            )
            assert buckets[-1][1] > 0
            p99 = next(le for le, count in buckets if count >= 0.99 * buckets[-1][1])
            row = dict(
                nodes=n,
                scheduled=args.scheduled,
                events=n * args.events,
                events_s=round(rate),
                ingest_cpu_s=round(ingest, 2),
                p99_upper_ms=p99 * 1000 if p99 != float("inf") else None,
                repair_cpu_s=round(used, 2),
                **{k: v for k, v in delta.items() if "_bucket{" not in k},
            )
            print(json.dumps(row), flush=True)
    finally:
        for p in processes:
            p.terminate()
        for p in processes:
            try:
                p.wait(timeout=10)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()


for size in args.nodes:
    with tempfile.TemporaryDirectory() as d:
        run(size, pathlib.Path(d))
