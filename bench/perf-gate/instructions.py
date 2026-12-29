#!/usr/bin/env python3
"""Instruction-count gate: a pull request's CPU paths against its merge base's, in instructions
per operation, counted by valgrind's cachegrind.

Instructions, unlike time, do not change with the runner: identical code counts the same on a
busy runner and a quiet one, so a threshold of 2% holds where the wall-clock gate needs 15%.
Each bench of `DIR/instructions` (crates/bench/src/bin/instructions.rs, which lists them as
`<name> <n>` lines) runs under `valgrind --tool=cachegrind --cache-sim=no` twice, for n
operations and for 2n: the difference over n is what one operation costs, and the process's
start and the bench's setup, the same in both, cancel. A bench regresses when the head's count
is over (1 + threshold) times the base's.

  instructions.py --base DIR --head DIR [--threshold 0.02]

It counts the user-space instructions of one process: not the kernel's (syscalls, fsync), not
waits, not cache misses, not contention between threads (bench/perf-gate/README.md).
"""
import argparse
import os
import subprocess
import sys
import tempfile

VALGRIND = ["valgrind", "--tool=cachegrind", "--cache-sim=no"]


def read_ir(path):
    """The instructions a cachegrind out file counts: its `summary:` line (Ir alone, with no
    cache simulated)."""
    for line in open(path):
        if line.startswith("summary:"):
            return int(line.split()[1])
    raise RuntimeError(f"{path}: no summary line: not a cachegrind out file")


def per_op(n, low, high):
    """One operation's instructions, of a run of n operations (`low`) and one of 2n (`high`)."""
    return (high - low) / n


def measure(bindir, valgrind=None):
    """Every bench of `bindir/instructions`, in instructions per operation; none if there is no
    binary (a merge base from before this gate)."""
    exe = os.path.join(bindir, "instructions")
    if not os.path.exists(exe):
        return {}
    valgrind = (valgrind or VALGRIND[:1]) + VALGRIND[1:]
    listed = subprocess.run([exe], check=True, capture_output=True, text=True).stdout.split("\n")
    out = {}
    with tempfile.TemporaryDirectory() as d:
        for name, n in (line.split() for line in listed if line.strip()):
            ir = []
            for k in (int(n), 2 * int(n)):
                f = os.path.join(d, f"{name}.{k}")
                subprocess.run([*valgrind, f"--cachegrind-out-file={f}", exe, name, str(k)],
                               check=True, capture_output=True, text=True)
                ir.append(read_ir(f))
            out[name] = per_op(int(n), *ir)
    return out


def judge(base, head, threshold):
    """(passes, rows): a row per bench either side has, (name, base, head, change, mark); a
    bench regresses when the head is over (1 + threshold) times the base."""
    rows = []
    for name in sorted(base.keys() | head.keys()):
        b, h = base.get(name), head.get(name)
        if b is None or h is None:
            rows.append((name, b, h, None, "new" if b is None else "gone"))
            continue
        change = h / b - 1
        mark = "regressed" if change > threshold else "improved" if change < -threshold else ""
        rows.append((name, b, h, change, mark))
    return not any(r[4] == "regressed" for r in rows), rows


def report(ok, rows, threshold):
    """The markdown table of the step summary."""
    cell = lambda x: "" if x is None else f"{x:.1f}"
    lines = [
        f"### Instructions per operation (cachegrind): {'passes' if ok else 'fails'}, "
        f"a bench fails over +{threshold:.0%}",
        "",
        "| bench | base | head | change | |",
        "|---|---:|---:|---:|---|",
    ]
    for name, b, h, change, mark in rows:
        lines.append(f"| {name} | {cell(b)} | {cell(h)} | {'' if change is None else f'{change:+.2%}'} | {mark} |")
    return "\n".join(lines) + "\n"


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--base", required=True)
    p.add_argument("--head", required=True)
    p.add_argument("--threshold", type=float, default=0.02)
    a = p.parse_args()
    ok, rows = judge(measure(a.base), measure(a.head), a.threshold)
    text = report(ok, rows, a.threshold)
    print(text)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        open(os.environ["GITHUB_STEP_SUMMARY"], "a").write(text)
    sys.exit(0 if ok else 1)


if __name__ == "__main__":
    main()
