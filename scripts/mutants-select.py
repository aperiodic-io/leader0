#!/usr/bin/env python3
"""Which tests can see each mutant of a diff (scripts/mutants.sh).

    mutants-select.py <list.json> <cov dir> <tests.txt> <out dir>
    mutants-select.py test                                  # its own check

- list.json: `cargo mutants --list --json`, the mutants of the diff.
- cov dir: one directory a test, each holding `name` ("<binary id> <test name>") and the
  `.profraw` files the test and every process it started wrote (mutants.sh's runner), and
  `objects`, the instrumented binaries, one a line.
- tests.txt: nextest's output of that run (`PASS [ 1.234s] (1/9) <binary id> <test name>`).

It fails if the coverage says nothing of the mutated files (`unmapped`).

A mutant changes only what runs its code, so a test that never ran a line of its span cannot
catch it. A mutant gets the tests of its own package (as cargo-mutants runs) that ran a line of
its span; a mutant of a `const` or `static` (whose lines never run: it is inlined) those that
ran a line naming it, or naming a const that does, and so on. A mutant no test reaches gets
every test, as before (a `const fn` run only at compile time, a line no test runs). Mutants with
the same tests are one group, written to out/n<k>.re (an anchored regex of each mutant's name, a
line each), out/n<k>.args (the args after `cargo nextest run`, a line each: .cargo/mutants.toml's,
its filterset narrowed to the group's tests), out/n<k>.targets (the cargo targets those tests
are in) and out/n<k>.timeout (seconds); those of every test
to out/all-<package>.*, which `confirm` adds what the narrowed groups missed to:

    mutants-select.py confirm <list.json> <out dir> <missed.txt>...

Not seen: a line a test runs only on some runs (a race, a retry) and a `const fn` run both at
compile time and by tests. nightly.yml, dispatched by hand, runs every mutant against every test.
"""

import json
import os
import re
import subprocess
import sys
import tomllib
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

# A package with no tests of its own, and the one whose tests run its code (mutants.sh's group()
# has cargo-mutants run that one's: `<group>.package`)
TESTED_BY = {"leader0-export-agents": "leader0-node-agents"}

DEF = re.compile(r"\b(?:const|static)\s+(?:mut\s+)?([A-Za-z_][A-Za-z0-9_]*)\s*:")


def item_name(text, line):
    """The const or static whose definition holds `line` (1-based), if any."""
    for i in range(line - 1, max(line - 30, 0) - 1, -1):
        m = DEF.search(text[i])
        if m:
            return m.group(1)
    return None


def uses(files, name):
    """{file: {line}} of each line of `files` ({file: [line text]}) naming `name`, and of each
    line naming a const or static defined on such a line, and so on."""
    seen, todo, found = set(), [name], {}
    while todo:
        n = todo.pop()
        if n in seen:
            continue
        seen.add(n)
        word = re.compile(r"\b%s\b" % re.escape(n))
        for f, text in files.items():
            for i, row in enumerate(text):
                if word.search(row):
                    found.setdefault(f, set()).add(i + 1)
                    m = DEF.search(row)
                    if m:
                        todo.append(m.group(1))
    return found


def wanted(m, files):
    """The lines that run a mutant's code: {file: {line}}."""
    f, span = m["file"], m["span"]
    lines = {f: set(range(span["start"]["line"], span["end"]["line"] + 1))}
    if m["function"] is None:
        name = item_name(files.get(f, []), span["start"]["line"])
        if name:
            for g, ls in uses(files, name).items():
                lines.setdefault(g, set()).update(ls)
    return lines


def grouped(mutants, files, ran):
    """[(tests, [mutant name])], a group's mutants of one package: `ran` is
    {(binary id, test name): {file: {line}}}; no tests means every test."""
    groups = {}
    for m in mutants:
        w = wanted(m, files)
        tests = frozenset(t for t, r in ran.items()
                          if t[0].split("::")[0] == TESTED_BY.get(m["package"], m["package"])
                          and any(r.get(f, set()) & ls for f, ls in w.items()))
        groups.setdefault((m["package"], tests), []).append(m["name"])
    return sorted(((t, names) for (_, t), names in groups.items()),
                  key=lambda g: (len(g[0]), g[1]))


def unmapped(mutants, ran):
    """Why the coverage says nothing of `mutants`, or None. No test for a mutant is right for a
    line none runs, which the coverage holds at no count: what is wrong is coverage that names no
    test, or none of the files of the diff's mutants (their `const`s have no code of their own):
    no profiles, paths that do not match, or files built only with a feature the run lacks."""
    if mutants and not ran:
        return "the coverage run named no test (cargo-nextest 0.9.116 or newer sets NEXTEST_TEST_NAME)"
    read = {f for r in ran.values() for f in r}
    changed = sorted({m["file"] for m in mutants if m["function"] is not None})
    if changed and not read & set(changed):
        return ("no test's coverage holds any of %s (no profiles, or built only with a feature"
                " this run lacks?)" % ", ".join(changed))
    return None


def narrowed(args, tests):
    """`args` (cargo nextest run's) with their filterset narrowed to `tests`."""
    if not tests:
        return list(args)
    only = " | ".join("(binary_id(=%s) & test(=%s))" % t for t in sorted(tests))
    out, i = [], 0
    while i < len(args):
        if args[i] == "-E" and i + 1 < len(args):
            out += ["-E", "(%s) & (%s)" % (args[i + 1], only)]
            i += 2
            continue
        out.append(args[i])
        i += 1
    return out if "-E" in args else out + ["-E", only]


def escaped(name):
    """`name` as a regex of the regex crate's, which cargo-mutants' -F takes (Python's
    re.escape escapes a space, which it refuses, and `<`, which it reads as a word boundary)."""
    return re.sub(r"([\\.+*?()|\[\]{}^$#&\-~])", r"\\\1", name)


def targets(tests):
    """The cargo target selection that builds the binaries of `tests` alone (nextest's binary ids:
    `pkg` the lib, `pkg::bin/x` a bin, `pkg::x` an integration test, which cargo builds the
    package's bins for): a mutant's build compiled every test target of its package, where its
    tests are in one (leader0-node: 7.5 s a mutant, most of a narrowed run)."""
    out = set()
    for binary, _ in tests:
        _, _, rest = binary.partition("::")
        kind, _, name = rest.rpartition("/")
        out.add("--lib" if not rest else "--%s=%s" % (kind or "test", name))
    return sorted(out)


def covered(test_dir, objects, sources):
    """The lines of `sources` a test ran: {file: {line}}, files relative to the tree."""
    raws = sorted(str(p) for p in test_dir.glob("*.profraw"))
    if not raws:
        return {}
    sysroot = subprocess.run(["rustc", "--print", "sysroot"], capture_output=True, text=True,
                             check=True).stdout.strip()
    host = re.search(r"host: (\S+)", subprocess.run(["rustc", "-vV"], capture_output=True,
                                                    text=True, check=True).stdout).group(1)
    tools = Path(sysroot) / "lib/rustlib" / host / "bin"
    data = test_dir / "t.profdata"
    subprocess.run([str(tools / "llvm-profdata"), "merge", "-sparse", "-o", str(data)] + raws,
                   check=True, capture_output=True)
    args = [str(tools / "llvm-cov"), "export", "-format=lcov", "-skip-functions",
            "-instr-profile", str(data), objects[0]]
    for o in objects[1:]:
        args += ["-object", o]
    out = subprocess.run(args + [os.path.abspath(s) for s in sources],
                         capture_output=True, text=True, check=True).stdout
    for p in [data] + [Path(r) for r in raws]:
        p.unlink()
    lines, f = {}, None
    for row in out.splitlines():
        if row.startswith("SF:"):
            f = lines.setdefault(os.path.relpath(row[3:]), set())
        elif row.startswith("DA:"):
            n, c = row[3:].split(",")[:2]
            if int(c) > 0:
                f.add(int(n))
    return lines


def main(list_json, cov, tests_txt, out):
    mutants = json.loads(Path(list_json).read_text())
    files = {str(p): p.read_text(errors="replace").splitlines()
             for p in Path(".").rglob("*.rs") if not {"target", ".git"} & set(p.parts)}
    sources = sorted({f for m in mutants for f in wanted(m, files)})
    cov = Path(cov)
    objects = [o for o in (cov / "objects").read_text().split("\n") if o]
    dirs = [d for d in cov.iterdir() if (d / "name").is_file()]
    with ThreadPoolExecutor(os.cpu_count() or 1) as pool:
        lines = list(pool.map(lambda d: covered(d, objects, sources), dirs))
    ran = {tuple((d / "name").read_text().split()): r for d, r in zip(dirs, lines)}
    why = unmapped(mutants, ran)
    if why:
        sys.exit("mutants-select: " + why)

    times = {}
    for row in Path(tests_txt).read_text(errors="replace").splitlines():
        m = re.search(r"PASS \[\s*([0-9.]+)s\] \([^)]*\) (\S+) (\S+)", row)
        if m:
            times[(m.group(2), m.group(3))] = float(m.group(1))
    toml = Path(".cargo/mutants.toml")
    args = tomllib.loads(toml.read_text()).get("additional_cargo_test_args", []) \
        if toml.exists() else []
    threads = os.cpu_count() or 1
    out = Path(out)
    out.mkdir(parents=True, exist_ok=True)
    def write(stem, names, tests, package):
        if names:
            (out / f"{stem}.re").write_text("".join("^%s$\n" % escaped(n) for n in names))
        (out / f"{stem}.args").write_text("".join(a + "\n" for a in narrowed(args, tests)))
        (out / f"{stem}.targets").write_text("".join(a + "\n" for a in targets(tests)))
        t = [v for x, v in times.items() if x in tests or not tests and x[0].split("::")[0]
             == TESTED_BY.get(package, package)] or [0.0]
        (out / f"{stem}.package").write_text(
            "--test-package=%s\n" % TESTED_BY[package] if package in TESTED_BY else "")
        # three times the instrumented run's (itself slower than the mutants' build)
        (out / f"{stem}.timeout").write_text("%d\n" % max(60, 3 * max(max(t), sum(t) / threads)))

    by_name = {m["name"]: m["package"] for m in mutants}
    for package in sorted(set(by_name.values())):
        write(f"all-{package}", [], frozenset(), package)
    k = 0
    for tests, names in grouped(mutants, files, ran):
        package = by_name[names[0]]
        if tests:
            write(f"n{k}", names, tests, package)
            k += 1
        else:
            with open(out / f"all-{package}.re", "a") as f:
                f.write("".join("^%s$\n" % escaped(n) for n in names))
        print("mutants-select: %d mutants of %s, %s" % (
            len(names), package, "%d tests" % len(tests) if tests else "every test"),
            file=sys.stderr)


# The packages nightly.yml's mutants job (dispatched by hand: no schedule) runs every mutant of
# against every test of its package (each shard's `run`), which `test` checks against the job
NIGHTLY = {"leader0-storage", "leader0-node"}


def confirm(list_json, out, *missed):
    """Add each mutant of the `missed` lists to its package's every-test group, unless nightly.yml
    runs it against every test: so a mutant is reported missed only if every test misses it, as
    before the narrowing, or nightly will say whether one does (a miss against the whole suite
    costs the whole suite: leader0-node's, 390 s on 4 threads)."""
    by_name = {m["name"]: m["package"] for m in json.loads(Path(list_json).read_text())}
    for f in missed:
        for name in Path(f).read_text().splitlines():
            if name in by_name and by_name[name] not in NIGHTLY:
                with open(Path(out) / f"all-{by_name[name]}.re", "a") as g:
                    g.write("^%s$\n" % escaped(name))


def test():
    files = {
        "a/src/lib.rs": ["pub const K: u32 = 1 + 1;", "const J: u32 = K * 2;",
                         "fn f() -> u32 { J }", "fn g() {}", "fn h() {}"],
        "b/src/lib.rs": ["fn u() -> u32 { a::K }"],
    }

    def mutant(name, line, function=True, package="a", file="a/src/lib.rs"):
        return {"name": name, "file": file, "package": package,
                "function": {"function_name": "x"} if function else None,
                "span": {"start": {"line": line}, "end": {"line": line}}}

    ran = {("a", "t_f"): {"a/src/lib.rs": {3}}, ("a", "t_g"): {"a/src/lib.rs": {4}},
           ("a::it", "t_u"): {"b/src/lib.rs": {1}}, ("b", "t_b"): {"a/src/lib.rs": {3, 4}}}
    g = dict((n, t) for t, ns in grouped([
        mutant("g", 4), mutant("f", 3), mutant("h", 5), mutant("K", 1, function=False),
        mutant("u", 1, package="b", file="b/src/lib.rs")], files, ran) for n in ns)
    assert g["g"] == {("a", "t_g")}, g  # the one test that runs it, of its own package
    assert g["f"] == {("a", "t_f")}, g
    assert g["h"] == frozenset(), g  # no test runs it: every test
    # a const: the lines naming it, and those naming a const that does (J in f)
    assert g["K"] == {("a", "t_f"), ("a::it", "t_u")}, g
    assert g["u"] == frozenset(), g  # b's tests that run it: none ran line 1 of b
    # mutants no test runs are a group a package: a group takes one package's tests and timeout
    # (#112's ran as one, its models' mutants under leader0-client's 60 s: 14 false timeouts)
    two = grouped([mutant("h", 5), mutant("u", 1, package="b", file="b/src/lib.rs")], files, ran)
    assert sorted(ns for _, ns in two) == [["h"], ["u"]], two
    # a package with no tests of its own: the tests of the one that has them, and no other's
    x = mutant("x", 3, package="leader0-export-agents")
    at = {"a/src/lib.rs": {3}}
    assert grouped([x], files, {("leader0-node-agents", "t"): at, ("leader0-cell", "t"): at}) == [
        ({("leader0-node-agents", "t")}, ["x"])]
    # a coverage run that says nothing of the mutated files is broken, not a diff no test runs:
    # every mutant would run against every test, under a timeout made of no times
    one = [mutant("f", 3)]
    assert unmapped(one, {}), "no test named"
    assert unmapped(one, {("a", "t"): {}}), "no profile"
    assert unmapped(one, {("a", "t"): {"b/src/lib.rs": set()}}), "other files alone"
    # a line no test runs is in the coverage, at no count: every test, and no error
    assert unmapped(one, {("a", "t"): {"a/src/lib.rs": set()}}) is None
    # a const's lines are no code of their own
    assert unmapped([mutant("K", 1, function=False)], {("a", "t"): {}}) is None
    assert unmapped([], {}) is None
    with __import__("tempfile").TemporaryDirectory() as d:
        Path(d, "list.json").write_text(json.dumps([{"name": "a.rs:1:1: f", "package": "a"},
                                                    {"name": "n.rs:1:1: f", "package": "leader0-node"}]))
        Path(d, "missed.txt").write_text("a.rs:1:1: f\nn.rs:1:1: f\n")
        Path(d, "all-a.re").write_text("^b$\n")
        confirm(Path(d, "list.json"), d, Path(d, "missed.txt"))
        assert Path(d, "all-a.re").read_text() == "^b$\n^a\\.rs:1:1: f$\n"
        # (nightly.yml runs leader0-node's against every test)
        assert not Path(d, "all-leader0-node.re").exists()
    # NIGHTLY is the packages nightly.yml's mutants job mutates
    job = Path(__file__).resolve().parent.parent / ".github/workflows/nightly.yml"
    if job.exists():
        text = job.read_text().split("\n  mutants:", 1)[1].split("\n  # ", 1)[0]
        assert set(re.findall(r"run \w+ (.*?) \|\|", text)) and NIGHTLY == {
            p for r in re.findall(r"run \w+ (.*?) \|\|", text)
            for p in re.findall(r"(?<!--test-package )-p (\S+)", r)}, NIGHTLY
    assert escaped("a.rs:1:2: replace f -> Vec<u8> with vec![]") == \
        r"a\.rs:1:2: replace f \-> Vec<u8> with vec!\[\]"
    # a group builds only the test targets its tests are in
    assert targets({("a", "t"), ("a::it", "u"), ("a::bin/x", "v"), ("a", "w")}) == \
        ["--bin=x", "--lib", "--test=it"]
    assert narrowed(["--profile=mutants", "-E", "not x"], {("a", "t")}) == \
        ["--profile=mutants", "-E", "(not x) & ((binary_id(=a) & test(=t)))"]
    assert narrowed(["-E", "not x"], frozenset()) == ["-E", "not x"]
    assert narrowed([], {("a", "t")}) == ["-E", "(binary_id(=a) & test(=t))"]
    print("mutants-select.py test: ok")


if __name__ == "__main__":
    if sys.argv[1:] == ["test"]:
        test()
    elif sys.argv[1:2] == ["confirm"]:
        confirm(*sys.argv[2:])
    else:
        main(*sys.argv[1:])
