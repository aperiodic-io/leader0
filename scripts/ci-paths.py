#!/usr/bin/env python3
"""The workflows' `paths` (ci.yml, models.yml) leave no file of the repository unchecked: ci.yml
runs for every file that scripts/docs-only.sh does not call documentation, but the models' own
sources, which models.yml runs for; and perf-gate.yml runs for every crate its binaries are built
from.

usage: scripts/ci-paths.py                 # checks every tracked file
       scripts/ci-paths.py test            # and its own check: a pattern that leaves a file out is caught
       scripts/ci-paths.py needs <range>   # the workflows that a change (a...b) must run
"""
import json
import re
import subprocess
import sys
import tomllib


def paths(workflow):
    """The `paths` of a workflow's `pull_request`, a list on one line (YAML's flow style, JSON)."""
    text = open(f".github/workflows/{workflow}.yml").read()
    return json.loads(re.search(r"^  pull_request:\n(?:    #.*\n)*    paths: (\[.*\])$", text, re.M)[1])


def glob(pattern):
    """GitHub's filter pattern as a regex: `**` any characters, `*` any but `/`."""
    return "".join({"**": ".*", "*": "[^/]*"}.get(t) or re.escape(t) for t in re.split(r"(\*\*|\*)", pattern) if t)


def runs(patterns, file):
    """Whether a change of `file` starts the workflow: the last pattern that matches it decides."""
    on = False
    for p in patterns:
        if re.fullmatch(glob(p.removeprefix("!")), file):
            on = not p.startswith("!")
    return on


def is_docs(file):
    # (scripts/docs-only.sh's own patterns, read from it: one place says what documentation is)
    script = open("scripts/docs-only.sh").read()
    code, docs = re.search(r"! grep -qE '([^']+)'.* ! grep -qvE '([^']+)'", script).groups()
    return not re.search(code, file) and bool(re.search(docs, file))


def unchecked(ci, models, files):
    return [f for f in files if not is_docs(f) and not runs(ci, f) and not runs(models, f)]


def measured():
    """The directories of the crates in the perf gate's binaries: leader0-node and leader0-bench,
    and leader0-storage's example, which its dev-dependencies are built for too."""
    # (every kind of table but dev-dependencies, a target's own too; a renamed dependency's `package`)
    def deps(manifest, dev):
        for name, table in manifest.items():
            if name == "target":
                for t in table.values():
                    yield from deps(t, dev)
            elif name in ("dependencies", "build-dependencies") or dev and name == "dev-dependencies":
                yield from ((d.get("package", n) if isinstance(d, dict) else n) for n, d in table.items())

    files = subprocess.run(["git", "ls-files", "crates/*/Cargo.toml", "clients/*/Cargo.toml"], check=True, capture_output=True, text=True).stdout.split()
    crates = {(m := tomllib.load(open(f, "rb")))["package"]["name"]: (f, m) for f in files}
    todo, seen = ["leader0-cluster", "leader0-bench", "leader0-storage"], set()
    while todo:
        name = todo.pop()
        if name in crates and name not in seen:
            seen.add(name)
            todo += deps(crates[name][1], name == "leader0-storage")
    return sorted(crates[name][0].removesuffix("Cargo.toml") for name in seen)


def unmeasured(perf):
    return [d for d in measured() if not runs(perf, d + "src/lib.rs")]


def main():
    if sys.argv[1:2] == ["needs"]:
        changed = subprocess.run(["git", "diff", "--name-only", "--no-renames", "-z", sys.argv[2]], check=True, capture_output=True, text=True).stdout.split("\0")[:-1]
        print(*(w for w in ("ci", "models", "perf-gate") if any(runs(paths(w), f) for f in changed)))
        return
    ci, models, perf = paths("ci"), paths("models"), paths("perf-gate")
    files = subprocess.run(["git", "ls-files", "-z"], check=True, capture_output=True, text=True).stdout.split("\0")[:-1]
    left = unchecked(ci, models, files)
    slow = unmeasured(perf)
    idle = [f for f in files if is_docs(f) and runs(ci, f)]
    if sys.argv[1:] == ["test"]:
        # a filter that leaves the storage crate out, and one with no exception for the pages the
        # config suite runs, are each found; both kinds of file are in the repository
        assert "crates/storage/src/log.rs" in unchecked(ci + ["!crates/storage/**"], models, files)
        assert any(f.startswith("docs/integrations/") for f in unchecked([p for p in ci if p != "docs/integrations/**"], models, files))
        assert "crates/models/src/wal.rs" in unchecked(ci, [], files)
        assert runs(ci, "Cargo.toml") and not runs(ci, "README.md") and not runs(ci, "docs/x/y.png")
        assert unmeasured(perf + ["!crates/wire/**"]) == ["crates/wire/"]
    for d in slow:
        print(f"::error::{d} is built into the perf gate's binaries, and perf-gate.yml's paths leave it out")
    for f in left:
        print(f"::error file={f}::a change to {f} runs neither ci.yml nor models.yml, and it is no documentation")
    for f in idle:
        print(f"::error file={f}::{f} is documentation (scripts/docs-only.sh), and ci.yml runs for it")
    if left or idle or slow:
        sys.exit(1)
    print(f"scripts/ci-paths.py: ok ({len(files)} files)")


if __name__ == "__main__":
    main()
