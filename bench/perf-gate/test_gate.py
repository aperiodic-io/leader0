#!/usr/bin/env python3
"""The perf gate's verdict on recorded samples: noise passes, a real regression fails.

  python3 bench/perf-gate/test_gate.py
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from gate import run, verdict  # noqa: E402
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

# The Go SDK's CPU path (BenchmarkProducerAndSubscriberPath, MB/s): its output read, and a base
# from before the benchmark (a test binary that runs none) is no sample.
from gate import go_mb_per_s  # noqa: E402

OUT = """goos: linux
BenchmarkProducerAndSubscriberPath-4   	     498	   2525801 ns/op	 324.33 MB/s	 4810479 B/op	    4108 allocs/op
BenchmarkProducerAndSubscriberPath-4   	     740	   1805563 ns/op	 453.71 MB/s	 4809970 B/op	    4108 allocs/op
PASS
"""
assert go_mb_per_s(OUT) == 453.71, go_mb_per_s(OUT)
assert go_mb_per_s("PASS\n") is None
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

# The single-stream rows: one producer on one stream at a fixed offered rate, owned vs plain.
# The msg/s rows are higher-is-better at the gate's threshold; the p50 latency rows are
# lower-is-better at 0.5, like the other latency rows.
SS_BASE = [10000.0, 10100.0, 9900.0, 10050.0, 10000.0]
SS_HEAD = [9950.0, 10080.0, 9920.0, 10040.0, 9980.0]
assert verdict(SS_BASE, SS_HEAD, 0.15)[0], "identical single-stream msg/s must pass"
assert not verdict(SS_BASE, [0.7 * x for x in SS_BASE], 0.15)[0], "30% slower single-stream must fail"
LAT_BASE = [100.0, 105.0, 98.0, 102.0, 100.0]
LAT_HEAD = [101.0, 104.0, 99.0, 103.0, 100.0]
assert verdict(LAT_BASE, LAT_HEAD, 0.5, lower=True)[0], "identical single-stream p50 must pass"
assert not verdict(LAT_BASE, [3.0 * x for x in LAT_BASE], 0.5, lower=True)[0], "3x slower p50 must fail"
print("perf-gate single-stream verdict: ok")

# The single-stream row helper passes the node dir and the driver separately: when the base's
# bench lacks the target or flag (a merge base from before --latency), only the driver falls
# back to the head's, never the node the row runs on.
seen = []
real_single_stream = _gate.single_stream
def fake_single_stream(bindir, work, port, kind, bench=None, **kw):
    seen.append((bindir, work, port, kind, bench))
    return {"msgs_per_sec": 1.0, "owned_p50_us": 1000}
_gate.single_stream = fake_single_stream
try:
    _gate.single_stream_row("base-dir", "head-dir", "/tmp", 3, "owned")
    _gate.single_stream_row("base-dir", "head-dir", "/tmp", 3, "mesh")
finally:
    _gate.single_stream = real_single_stream
assert seen == [("base-dir", "/tmp", 18030, "owned", "head-dir"),
                ("base-dir", "/tmp", 18035, "mesh", "head-dir")], seen
print("perf-gate single-stream base node separate from driver: ok")

# The --latency flag is what a merge base lacks: pipelines() must find it in --help.
from unittest import mock as _mock  # noqa: E402

class FakeProc:
    def __init__(self, stdout=""):
        self.stdout = stdout
        self.returncode = 0

def _fake_run(cmd, **kw):
    if cmd[1] == "--help":
        return FakeProc("Usage: leader0-bench <TARGET>\\n    --latency\\n    --takeovers")
    return FakeProc()

with _mock.patch.object(_gate.subprocess, "run", _fake_run), \
     _mock.patch.object(_gate.os.path, "exists", lambda p: True):
    assert _gate.pipelines("/fake", "--latency"), "--latency must be detected"
    assert _gate.pipelines("/fake", "--takeovers"), "--takeovers must be detected"
    assert not _gate.pipelines("/fake", "--nonexistent"), "a missing flag must not be detected"
print("perf-gate pipelines detects --latency: ok")
