#!/usr/bin/env python3
"""Instruction-count gate: a pull request's CPU paths against its merge base's, in instructions
per operation, counted by valgrind's cachegrind.

Instructions, unlike time, do not change with the runner: identical code counts the same on a
busy runner and a quiet one, so a threshold of 2% holds where the wall-clock gate needs 15%.
Each bench of `DIR/instructions` (crates/bench/src/bin/instructions.rs, which lists them as
`<name> <n> <generation>` lines) runs under `valgrind --tool=cachegrind --cache-sim=no` twice, for n
operations and for 2n: the difference over n is what one operation costs, and the process's
start and the bench's setup, the same in both, cancel. A bench fails when the head's count is
over (1 + threshold) times the base's, under (1 - FLOOR) times it, or none, and when the base
has a bench the head does not (`judge`, `FAILS`).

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
# A bench under (1 - FLOOR) times its base's count fails: its work went, unless it was meant to
FLOOR = 0.5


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
    """Every bench of `bindir/instructions`, as (generation, instructions per operation); none if
    there is no binary (a merge base from before this gate)."""
    exe = os.path.join(bindir, "instructions")
    if not os.path.exists(exe):
        return {}
    valgrind = (valgrind or VALGRIND[:1]) + VALGRIND[1:]
    out = {}
    with tempfile.TemporaryDirectory() as d:
        for line in filter(str.strip, run([exe]).split("\n")):
            name, n, gen = (line.split() + ["1"])[:3]
            ir = []
            for k in (int(n), 2 * int(n)):
                f = os.path.join(d, f"{name}.{k}")
                run([*valgrind, f"--cachegrind-out-file={f}", exe, name, str(k)])
                ir.append(read_ir(f))
            out[name] = (int(gen), per_op(int(n), *ir))
    return out


def run(cmd):
    """A command's output; if it fails, an error with the command and the end of what it wrote."""
    try:
        return subprocess.run(cmd, check=True, capture_output=True, text=True).stdout
    except subprocess.CalledProcessError as e:
        raise RuntimeError(f"{' '.join(cmd)}: exit {e.returncode}\n{e.stdout[-2000:]}{e.stderr[-4000:]}") from None


# What fails, and what each is to its author
FAILS = {
    "regressed": "more instructions an operation than the base's, over the threshold",
    "gone": "a bench the base has is gone from the head: a listing that prints nothing, no "
            "binary, a rename or a removal. Keep a bench's name; a removal fails this gate, for "
            "its reviewer to accept knowingly",
    "no work": "a bench of no instructions an operation: its work is gone",
    "dropped": f"under {1 - FLOOR:.0%} of the base's instructions: an operation the compiler "
               "dropped, or a bench emptied. If the drop is meant (an optimisation, a smaller "
               "workload), bump the bench's generation in BENCHES "
               "(crates/bench/src/bin/instructions.rs): it is compared with nothing once",
}


def judge(base, head, threshold):
    """(passes, rows): a row per bench either side has, (name, base, head, change, mark), of
    sides of (generation, instructions per operation). A bench fails when the base has it and
    the head does not, when the head counts no work, over (1 + threshold) times the base, or
    under (1 - FLOOR) times it; a new generation of a bench is compared with nothing."""
    rows = []
    for name in sorted(base.keys() | head.keys()):
        (bg, b), (hg, h) = base.get(name, (None, None)), head.get(name, (None, None))
        if h is None:
            rows.append((name, b, h, None, "gone"))
        elif h <= 0:
            rows.append((name, b, h, None, "no work"))
        elif b is None or bg != hg:
            rows.append((name, b, h, None, "new" if b is None else "re-baselined"))
        else:
            change = h / b - 1
            mark = ("regressed" if change > threshold else "dropped" if change < -FLOOR
                    else "improved" if change < -threshold else "")
            rows.append((name, b, h, change, mark))
    return not any(r[4] in FAILS for r in rows), rows


def report(ok, rows, threshold):
    """The markdown table of the step summary."""
    cell = lambda x: "" if x is None else f"{x:.1f}"
    lines = [
        f"### Instructions per operation (cachegrind): {'passes' if ok else 'fails'}, "
        f"a bench fails over +{threshold:.0%}, under -{FLOOR:.0%}, or gone",
        "",
        "| bench | base | head | change | |",
        "|---|---:|---:|---:|---|",
    ]
    for name, b, h, change, mark in rows:
        lines.append(f"| {name} | {cell(b)} | {cell(h)} | {'' if change is None else f'{change:+.2%}'} | {mark} |")
    lines += ["", *(f"- **{m}**: {why}" for m, why in FAILS.items() if any(r[4] == m for r in rows))]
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
