#!/usr/bin/env python3
"""The instruction-count gate's verdict and its runs under valgrind, on a stand-in valgrind and
bench: a head 2% worse per operation fails, the same count passes, the work outside the
operations (setup, the process's start) is no part of the count.

  python3 bench/perf-gate/test_instructions.py
"""
import os
import stat
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from instructions import judge, measure, per_op, read_ir, report  # noqa: E402

# A cachegrind out file's total is its `summary:` line (`--cache-sim=no`: Ir alone)
with tempfile.TemporaryDirectory() as d:
    f = os.path.join(d, "cachegrind.out")
    open(f, "w").write("# callgrind format\nversion: 1\ncmd: x\nevents: Ir\nfl=a.rs\n1 7\nsummary: 1234567\n")
    assert read_ir(f) == 1234567
    open(f, "w").write("events: Ir\n")
    try:
        read_ir(f)
        raise AssertionError("an out file with no total must be refused")
    except RuntimeError as e:
        assert "summary" in str(e), e
print("instructions: out file: ok")

# Per operation: the difference of a run of 2n and one of n, so what both runs do (the process's
# start, the bench's setup) cancels
assert per_op(100, 5_000 + 100 * 42, 5_000 + 200 * 42) == 42.0
print("instructions: per operation: ok")

# The verdict: over 2% more per operation fails; as many, fewer, or a bench either side lacks passes
ok, rows = judge({"a": 1000.0, "b": 1000.0, "gone": 5.0}, {"a": 1019.0, "b": 980.0, "new": 7.0}, 0.02)
assert ok, rows
assert [r[0] for r in rows] == ["a", "b", "gone", "new"], rows
ok, rows = judge({"a": 1000.0, "b": 1000.0}, {"a": 1021.0, "b": 1000.0}, 0.02)
assert not ok and [r[0] for r in rows if r[4] == "regressed"] == ["a"], rows
# (a base of no benches at all, a merge base from before this gate, judges nothing and passes)
ok, rows = judge({}, {"a": 3.0}, 0.02)
assert ok and rows[0][4] == "new", rows
text = report(*judge({"a": 1000.0}, {"a": 1100.0}, 0.02), 0.02)
for want in ("| a | 1000.0 | 1100.0 | +10.00% | regressed |", "fails", "2%"):
    assert want in text, f"{want!r} not in:\n{text}"
assert "passes" in report(*judge({"a": 1000.0}, {"a": 1000.0}, 0.02), 0.02)
print("instructions: verdict: ok")


def script(path, body):
    open(path, "w").write(f"#!{sys.executable}\n{body}")
    os.chmod(path, os.stat(path).st_mode | stat.S_IEXEC)


# Measuring: each bench the binary lists (`<name> <n>`) is run under valgrind at n and 2n. The
# stand-in valgrind writes the out file of a bench whose operations cost `COST`
# each (`dec`'s 200), after a start and a setup of 1,000,000, which cancel.
with tempfile.TemporaryDirectory() as d:
    for side in ("base", "head"):
        os.mkdir(os.path.join(d, side))
        script(os.path.join(d, side, "instructions"), "print('enc 10'); print('dec 30')\n")
    fake = os.path.join(d, "valgrind")
    script(fake, """import sys, os
args = sys.argv[1:]
assert "--tool=cachegrind" in args and "--cache-sim=no" in args, args
out = next(a.split("=", 1)[1] for a in args if a.startswith("--cachegrind-out-file="))
name, n = args[-2], int(args[-1])
cost = 200 if name == "dec" else int(os.environ["COST"])
open(out, "w").write(f"events: Ir\\nsummary: {1_000_000 + cost * n}\\n")
""")
    os.environ["COST"] = "100"
    base = measure(os.path.join(d, "base"), [fake])
    assert base == {"enc": 100.0, "dec": 200.0}, base
    os.environ["COST"] = "103"
    head = measure(os.path.join(d, "head"), [fake])
    ok, rows = judge(base, head, 0.02)
    assert not ok and [r[0] for r in rows if r[4] == "regressed"] == ["enc"], rows
    # a side with no binary, a merge base from before this gate, measures none
    os.mkdir(os.path.join(d, "old"))
    assert measure(os.path.join(d, "old"), [fake]) == {}
print("instructions: measure: ok")
