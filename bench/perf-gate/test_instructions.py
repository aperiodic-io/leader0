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

# The verdict, of (generation, instructions per operation) a bench. Over 2% more fails; as many,
# or up to 50% fewer, passes; a bench the head adds passes.
g = lambda **kw: {k: (1, v) for k, v in kw.items()}
ok, rows = judge(g(a=1000.0, b=1000.0), g(a=1019.0, b=985.0, new=7.0), 0.02)
assert ok, rows
assert [(r[0], r[4]) for r in rows] == [("a", ""), ("b", ""), ("new", "new")], rows
ok, rows = judge(g(a=1000.0, b=1000.0), g(a=1021.0, b=1000.0), 0.02)
assert not ok and [r[0] for r in rows if r[4] == "regressed"] == ["a"], rows
ok, rows = judge(g(a=1000.0), g(a=600.0), 0.02)
assert ok and rows[0][4] == "improved", rows
# A bench the base has and the head lacks fails: a rename, a removal, a listing that prints
# nothing, a head with no binary at all (a pull request that deletes the benches)
ok, rows = judge(g(a=1000.0, b=5.0), g(a=1000.0), 0.02)
assert not ok and [(r[0], r[4]) for r in rows] == [("a", ""), ("b", "gone")], rows
ok, rows = judge(g(a=1000.0, b=5.0), {}, 0.02)
assert not ok and {r[4] for r in rows} == {"gone"}, rows
# A bench emptied of its work fails: no instructions at all, or under half the base's (an
# operation the compiler dropped, a mutant that empties it), new or not
for head in (g(a=0.0), g(a=499.0), g(a=-3.0)):
    ok, rows = judge(g(a=1000.0), head, 0.02)
    assert not ok and rows[0][4] in ("no work", "dropped"), (head, rows)
ok, rows = judge({}, g(a=0.0), 0.02)
assert not ok and rows[0][4] == "no work", rows
# ... unless its author says the drop is meant: a new generation of the bench (BENCHES) is
# compared with nothing, whatever it counts but nothing
ok, rows = judge(g(a=1000.0), {"a": (2, 10.0)}, 0.02)
assert ok and rows[0][4] == "re-baselined", rows
ok, rows = judge(g(a=1000.0), {"a": (2, 0.0)}, 0.02)
assert not ok and rows[0][4] == "no work", rows
# (a base of no benches at all, a merge base from before this gate, judges nothing and passes)
ok, rows = judge({}, g(a=3.0), 0.02)
assert ok and rows[0][4] == "new", rows
text = report(*judge(g(a=1000.0), g(a=1100.0), 0.02), 0.02)
for want in ("| a | 1000.0 | 1100.0 | +10.00% | regressed |", "fails", "2%"):
    assert want in text, f"{want!r} not in:\n{text}"
assert "passes" in report(*judge(g(a=1000.0), g(a=1000.0), 0.02), 0.02)
# (each failure says what to do about it)
for head, want in ((g(a=400.0), "generation"), ({}, "gone"), (g(a=0.0), "no work")):
    text = report(*judge(g(a=1000.0), head, 0.02), 0.02)
    assert want in text and "fails" in text, f"{want!r} not in:\n{text}"
print("instructions: verdict: ok")


def script(path, body):
    open(path, "w").write(f"#!{sys.executable}\n{body}")
    os.chmod(path, os.stat(path).st_mode | stat.S_IEXEC)


# Measuring: each bench the binary lists (`<name> <n> [<generation>]`, 1 by default) is run under valgrind at n and 2n. The
# stand-in valgrind writes the out file of a bench whose operations cost `COST`
# each (`dec`'s 200), after a start and a setup of 1,000,000, which cancel.
with tempfile.TemporaryDirectory() as d:
    for side in ("base", "head"):
        os.mkdir(os.path.join(d, side))
        script(os.path.join(d, side, "instructions"), "print('enc 10'); print('dec 30 2')\n")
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
    assert base == {"enc": (1, 100.0), "dec": (2, 200.0)}, base
    os.environ["COST"] = "103"
    head = measure(os.path.join(d, "head"), [fake])
    ok, rows = judge(base, head, 0.02)
    assert not ok and [r[0] for r in rows if r[4] == "regressed"] == ["enc"], rows
    # a side with no binary, a merge base from before this gate, measures none
    os.mkdir(os.path.join(d, "old"))
    assert measure(os.path.join(d, "old"), [fake]) == {}
    # a run that fails is an error that says why: its command and what it wrote
    script(fake, "import sys; print('==1== valgrind: the bench crashed', file=sys.stderr); sys.exit(1)\n")
    try:
        measure(os.path.join(d, "head"), [fake])
        raise AssertionError("a failed run must not be measured")
    except RuntimeError as e:
        assert "the bench crashed" in str(e) and "enc" in str(e), e
print("instructions: measure: ok")
