#!/usr/bin/env python3
"""The perf gate's verdict on recorded samples: noise passes, a real regression fails.

  python3 bench/perf-gate/test_gate.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from gate import run, shard, verdict  # noqa: E402
import tempfile  # noqa: E402

# A mesh row of identical code that once flaked a gate: head's code byte-identical to three heads that had passed.
BASE = [596e3, 623e3, 331e3, 499e3, 413e3]
HEAD = [498e3, 332e3, 411e3, 498e3, 410e3]

assert verdict(BASE, HEAD, 0.15)[0], "identical code must pass"
# 25% slower under the same noise, pair for pair
assert not verdict(BASE, [0.75 * x for x in BASE], 0.15)[0], "25% slower, same noise, must fail"
# 25% slower than that head, against the same base: the noise does not hide it
assert not verdict(BASE, [0.75 * x for x in HEAD], 0.15)[0], "25% slower than that head must fail"
# the storage row: stable, identical
assert verdict([1000, 1001, 999, 1000, 1000], [1000, 999, 1001, 1000, 1000], 0.15)[0]
print("perf-gate verdict: ok")

# A bench that hangs (a runner whose disk stalls, the storage row) says what it got to: the
# lines it printed before the timeout, and the files of its directory, not a bare TimeoutExpired.
with tempfile.TemporaryDirectory() as d:
    open(os.path.join(d, "seg-0"), "wb").write(b"x" * 1234)
    hang = "import sys,time; print('wrote 3 groups', flush=True); print('fsync', file=sys.stderr, flush=True); time.sleep(30)"
    try:
        run([sys.executable, "-c", hang], 1, d)
        raise AssertionError("a hang must fail")
    except RuntimeError as e:
        msg = str(e)
        for want in ("timed out after 1 s", "wrote 3 groups", "fsync", "seg-0", "1234"):
            assert want in msg, f"{want!r} not in: {msg}"
print("perf-gate timeout report: ok")

# A stall, where less is better (the write-caching mesh's worst ack wait, ms). A roll that
# zero-filled its segment on the WAL thread, against one with it reserved (4 runs each):
# it must fail; the same code's spread of stalls must pass at the row's threshold (0.5).
ZEROED = [2069, 1937, 1400, 1663]
RESERVED = [346, 559, 335, 751]
assert not verdict(RESERVED, ZEROED, 0.5, lower=True)[0], "1.4-2.1 s stalls against 0.3-0.75 s must fail"
assert verdict([1072, 243, 235, 331], [253, 248, 1551, 220], 0.5, lower=True)[0], "the release against itself must pass"
assert verdict(ZEROED, RESERVED, 0.5, lower=True)[0], "fewer stalls pass"
print("perf-gate stall verdict: ok")

# The write-caching mesh's node CPU per message (us), where less is better, at its threshold
# (0.08). An allocator that gave freed pages back at once (purge delay 0), against 250 ms,
# 6 alternating runs each: the 0 is a regression and must fail; identical
# builds (250 ms against itself) must pass.
PURGE_0 = [2.177, 2.023, 2.101, 1.774, 2.010, 2.001]
PURGE_250 = [1.981, 1.850, 1.668, 1.550, 1.801, 1.826]
assert not verdict(PURGE_250, PURGE_0, 0.08, lower=True)[0], "page faults (+10% CPU/msg) must fail"
assert verdict(PURGE_0, PURGE_250, 0.08, lower=True)[0], "less CPU per message passes"
SAME_A = [1.664, 1.743, 1.845, 2.064, 1.940, 1.926]
SAME_B = [1.966, 1.726, 1.914, 1.888, 1.799, 1.807]
assert verdict(SAME_A, SAME_B, 0.08, lower=True)[0] and verdict(SAME_B, SAME_A, 0.08, lower=True)[0], "identical builds must pass"
print("perf-gate CPU per message verdict: ok")

# Values under 1 are judged as they are (the CPU per message row is ~0.7 us: a floor of 1 read
# every sample as 1, a row that could not fail). One build in two sessions, 5 runs each:
ONE = [0.646, 0.666, 0.684, 0.718, 0.728]
AGAIN = [0.658, 0.742, 0.741, 0.675, 0.732]
assert not verdict(ONE, [1.2 * x for x in ONE], 0.08, lower=True)[0], "20% more CPU/msg under 1 us must fail"
assert verdict(ONE, AGAIN, 0.08, lower=True)[0] and verdict(AGAIN, ONE, 0.08, lower=True)[0], "identical builds must pass"
assert verdict([0, 0], [0, 0], 0.5, lower=True)[0], "a stall of 0 ms on both sides passes"
print("perf-gate verdict under 1: ok")

# The Go SDK's CPU path (BenchmarkProducerAndSubscriberPath, MB/s): its output read, and a test
# binary that runs none is no sample: every merge base has the benchmark, so its row fails, never
# compares the head with itself.
from gate import go_mb_per_s  # noqa: E402

OUT = """goos: linux
BenchmarkProducerAndSubscriberPath-4   	     498	   2525801 ns/op	 324.33 MB/s	 4810479 B/op	    4108 allocs/op
BenchmarkProducerAndSubscriberPath-4   	     740	   1805563 ns/op	 453.71 MB/s	 4809970 B/op	    4108 allocs/op
PASS
"""
assert go_mb_per_s(OUT) == 453.71, go_mb_per_s(OUT)
assert go_mb_per_s("PASS\n") is None
import gate as _g  # noqa: E402
_saved_run, _g.run = _g.run, lambda cmd, timeout, d: type("R", (), {"stdout": "PASS\n"})()
try:
    _g.go_sdk("base-dir", "/tmp")
    raise AssertionError("a Go SDK that runs no benchmark is a sample")
except RuntimeError as e:
    assert "BenchmarkProducerAndSubscriberPath" in str(e), e
finally:
    _g.run = _saved_run
# slice growth by doubling (21% of a producer's CPU), against
# the batch encoded at its size (5 runs each): must fail; the fix against itself passes
GROWN = [81.65, 93.64, 92.12, 85.73, 93.72]
SIZED = [324.33, 330.07, 452.66, 453.71, 317.04]
assert not verdict(SIZED, GROWN, 0.15)[0], "the Go SDK's slice growth (3.5x slower) must fail"
assert verdict(SIZED, list(reversed(SIZED)), 0.15)[0], "the same build's spread must pass"
print("perf-gate Go SDK row: ok")

# The owned row compares base nodes with base nodes and head nodes with head nodes: when the
# base's driver is the head's (a base before the owned target), only the driver falls back,
# never the node the row runs. The row helper must pass the node dir and driver separately.
import gate as _gate  # noqa: E402
seen = []
real_owned = _gate.owned
def fake_owned(bindir, work, port, bench=None):
    seen.append((bindir, work, port, bench))
    return {"msgs_per_sec": 1.0, "takeover_ms": 1.0}
_gate.owned = fake_owned
try:
    _gate.owned_row("base-dir", "head-dir", "/tmp", 3)
finally:
    _gate.owned = real_owned
assert seen == [("base-dir", "/tmp", 18030, "head-dir")], seen
print("perf-gate owned base node separate from driver: ok")

# The single-stream rows: one owned stream against one plain stream at the same shape (one
# producer, batches of 100, one append in flight, 3 nodes, 2 copies, fsync before the ack). Each
# runs unthrottled: a fixed offered rate below capacity made msg/s the offered rate (10,016.7 on
# every run), a row that cannot fail. With one append in flight, nothing queues behind it, so the
# same run's ack p99 is the path's latency, not a queue's. The p99 is in microseconds.
import json as _json  # noqa: E402
cmds, configs = [], []
class FakeNode:
    pid = 0
    def send_signal(self, _): pass
    def wait(self): pass
def fake_subprocess_run(cmd, **kw):  # `leader0-node init`: the nodes' configs as it writes them
    d = cmd[cmd.index("--dir") + 1]
    for i in range(3):
        _json.dump({"flush_delay_ms": 0}, open(f"{d}/node-{i}.json", "w"))
def fake_run(cmd, timeout, d):  # the bench: what it was asked, and its report
    cmds.append(cmd)
    configs.extend(_json.load(open(f"{d}/node-{i}.json")) for i in range(3))
    owned = cmd[1] == "owned"
    open(cmd[cmd.index("--json") + 1], "w").write(_json.dumps(
        {"msgs_per_sec": 160e3 if owned else 170e3, "ack_p99_us": 900 if owned else 800}) + "\n")
saved = (_gate.subprocess.run, _gate.subprocess.Popen, _gate.wait_port, _gate.cpu_secs, _gate.run)
_gate.subprocess.run, _gate.subprocess.Popen = fake_subprocess_run, lambda *a, **kw: FakeNode()
_gate.wait_port, _gate.cpu_secs, _gate.run = (lambda port: None), (lambda pid: 0.0), fake_run
_gate.HEAD = "head-dir"  # (main sets it: the mesh's driver when a directory has no leader0-bench)
try:
    with tempfile.TemporaryDirectory() as w:
        got = _gate.single_stream("base-dir", w, 18030, "head-dir")
finally:
    (_gate.subprocess.run, _gate.subprocess.Popen, _gate.wait_port, _gate.cpu_secs, _gate.run) = saved
assert got == (160e3, 900, 170e3, 800), got
assert [c[:2] for c in cmds] == [["head-dir/leader0-bench", "owned"], ["head-dir/leader0-bench", "mesh"]], cmds
arg = lambda c, f: c[c.index(f) + 1] if f in c else None
for c in cmds:
    assert (arg(c, "--producers"), arg(c, "--batch")) == ("1", "100"), c
    assert arg(c, "--rate") in (None, "0"), f"a single-stream run must be unthrottled: {c}"
    assert "--pipelined" not in c, f"one append in flight, as an owner has: {c}"
assert arg(cmds[1], "--copies") == "2" and "--latency" in cmds[1], cmds[1]
assert all(c["flush_delay_ms"] == 0 for c in configs), "a cell refuses write caching"
# a head whose ack is 3x slower fails its row; the same code's spread passes
P99_BASE = [880.0, 910.0, 1250.0, 870.0, 905.0]
P99_SAME = [900.0, 1400.0, 890.0, 915.0, 880.0]
assert not verdict(P99_BASE, [3 * x for x in P99_BASE], 0.5, lower=True)[0], "a 3x slower ack p99 must fail"
assert verdict(P99_BASE, P99_SAME, 0.5, lower=True)[0], "the same code's p99 spread must pass"
print("perf-gate single-stream rows: ok")

# Many streams on one node: the row drives the node of
# its own side, with the head's bench where the base has no `streams` target, and reads the mix's
# ack p99, not the load's.
cmds.clear()
def fake_streams(cmd, timeout, d):
    cmds.append((cmd, _json.load(open(f"{d}/node-0.json"))))
    open(cmd[cmd.index("--json") + 1], "w").write(
        _json.dumps({"step": "load", "ack": {"p99_ms": 90.0}}) + "\n" + _json.dumps({"step": "mix", "ack": {"p99_ms": 7.5}}) + "\n")
nodes = []
def fake_init(cmd, **kw):
    _json.dump({}, open(f"{cmd[cmd.index('--dir') + 1]}/node-0.json", "w"))
saved = (_gate.subprocess.run, _gate.subprocess.Popen, _gate.wait_port, _gate.run)
_gate.subprocess.run, _gate.wait_port, _gate.run = fake_init, (lambda port: None), fake_streams
_gate.subprocess.Popen = lambda cmd, **kw: nodes.append(cmd) or FakeNode()
try:
    with tempfile.TemporaryDirectory() as w:
        got = _gate.many_streams("base-dir", w, 18030, "head-dir")
finally:
    (_gate.subprocess.run, _gate.subprocess.Popen, _gate.wait_port, _gate.run) = saved
assert got == 7.5, got
[(cmd, cfg)] = cmds
assert cmd[:2] == ["head-dir/leader0-bench", "streams"] and nodes[0][0] == "base-dir/leader0-node", (cmd, nodes)
assert not cfg.keys() & {"flush_delay_ms", "hot_streams_bytes"}, "a cell has neither"
# a node half as slow again at its tail, against its base (alternating runs)
ONCE = [15.4, 15.6, 15.9, 15.6, 11.8]
TWICE = [22.0, 22.2, 23.3, 22.9, 22.6]
assert not verdict(ONCE, TWICE, 0.25, lower=True)[0], "a slower tail must fail"
assert verdict(ONCE, ONCE[::-1], 0.25, lower=True)[0], "the same build's spread must pass"
print("perf-gate many streams row: ok")

# The rows can be run in parts (`--shard k/n`): together they run each row once, and a
# shard that is not one, or that would judge nothing, is refused rather than passed
ROWS = list(range(14))
for n in (1, 2, 3, 14):
    assert sorted(sum((shard(ROWS, f"{k}/{n}") for k in range(n)), [])) == ROWS, n
for bad in ("3/3", "-1/3", "0/0", "0/15", "1", "a/b"):
    try:
        shard(ROWS, bad)
    except SystemExit as e:
        assert e.code not in (0, None), bad
    else:
        raise AssertionError(f"--shard {bad} must be refused")
print("perf-gate shards: ok")


# A run whose node refused writes for want of disk is no number: the gate says so and stops, as a
# 0 msg/s that read as the head's was not (the 16-producer single-record row on a full runner).
import tempfile as _tf  # noqa: E402
with _tf.TemporaryDirectory() as d:
    open(os.path.join(d, "n0.log"), "w").write("1 node 0 serves on 127.0.0.1:1\n")
    _gate.refused_for_room(d)
    open(os.path.join(d, "n1.log"), "w").write(
        "2 clients' writes are refused till there is room: this node's disk has 5 bytes free\n")
    try:
        _gate.refused_for_room(d)
        raise AssertionError("a run on a full disk was taken for a number")
    except RuntimeError as e:
        assert "n1.log" in str(e) and "disk filled" in str(e), e
print("perf-gate refuses a run on a full disk: ok")
