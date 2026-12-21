#!/usr/bin/env python3
"""Formal-coverage gate: every line a pull request adds or changes in the product crates must be
executed by a formal check (a `proptest!` property or deterministic invariant/model test in a
module named `props` or `model`, or `props_*` / `model_*`). Kani proofs and the Rust protocol
models (`crates/models`) do not report lines; the property and model tests beside them do.

usage: scripts/formal-gate.py <lcov of the formal checks> <base ref> [--without <feature>]
       scripts/formal-gate.py test   # its own check (the formal-coverage job runs it first)

Top-level items gated by `test`, `all(test, ...)`, or `kani` are test code, and so is a module's
file that its parent declares so (`#[cfg(test)] mod tests;`); the code after each item stays gated.
A line of a new file that git finds moved byte for byte from elsewhere in the diff (`--color-moved`,
whitespace included) is not a changed line: a file split is gated on what it changes, not on what
it moves. A line moved and edited in any way, re-indented included, is gated.
A hunk the monorepo's rename made (scripts/rename-precog.sh --filter of its removed lines is its
added lines but for whitespace and the trailing comma of a list laid out vertically: rustfmt's
reflow) is no change either.
A changed file with lines to gate and no record in the lcov fails the gate (no coverage data, or
paths that do not match, would otherwise pass every line), unless it holds only declarations
(DECLARATIONS, or any file whose changed code is `mod` and `use` items only), or the lcov is of a build `--without` a feature the file is gated on whole
(`#![cfg(feature = "...")]`: Leader0's build, the design notes §6.2).
Lines llvm-cov does not instrument (declarations, comments, generic code never instantiated),
and lines of closing brackets only (llvm counts an untaken `else` there), are not gated either.
"""
import os
import re
import subprocess
import sys
import tempfile

RENAME = os.path.join(os.path.dirname(os.path.abspath(__file__)), "rename-precog.sh")
# Every crate's src/ in crates/ and clients/ (whatever an export holds of them), but the protocol
# models' (crates/models, crates/models-private: their tests are the formal checks), the benches'
# and the acceptance suite's (test support, never in a build that ships), and the harness's
GATED = ("crates/*/src/", "clients/*/src/")
NOT_GATED = (":(exclude)crates/models/", ":(exclude)crates/models-private/", ":(exclude)crates/bench/", ":(exclude)crates/acceptance/", ":(exclude)crates/harness/")
# Process setup, transport setup, and test-only sources are outside the gate, and so is every
# crate's binaries' `src/bin/` (a main: argument parsing and process setup).
EXEMPT = {
    "crates/cluster/src/bin/": "the leader0-node binary: its main",
    "crates/cluster/src/cli.rs": "the leader0-node CLI: argument parsing and process setup",
    "crates/tenancy/src/bin/": "the Enterprise leader0-node CLI: the tenants' commands' argument parsing",
    "crates/node/src/bin/": "the leader0-node-single CLI: argument parsing and process setup",
    "crates/node/src/community.rs": "the leader0-node-single CLI's body, which a build with an addon's binary runs too",
    "crates/node/src/sigterm.rs": "process setup: SIGTERM's thread (the drain it starts is gated)",
    "crates/node/src/panics.rs": "process setup: the panic hook, which aborts (an abort writes no coverage; its rule and its abort are tested, spec/README.md)",
    "crates/wire/src/transport.rs": "TCP dialing and DNS resolution",
    "clients/rust/src/testkit.rs": "Docker testkit harness for standalone Rust SDK tests",
    "crates/gateway-community/src/main.rs": "the leader0-gateway-community binary: its tenancy, and serve.rs",
    "crates/gateway-community/src/serve.rs": "the gateways' CLI: argument parsing and process setup",
    "crates/tenancy/src/main.rs": "the leader0-gateway binary: its tenancy, and the gateway's serve.rs",
    "crates/cli/src/main.rs": "the leader0 CLI's main: the environment and the exit status",
    "crates/kafka/src/main.rs": "the leader0-kafka binary: its config file and process setup",
    "crates/node/src/test_util.rs": "test code: the log capture the node's dependents' tests share (`test-util`)",
}
# Files of declarations only (`mod`, `pub use`): llvm-cov gives them no record at all.
# What a build `--without` a feature holds (ci.yml's test-leader0, the design notes §6.5): the
# formal-coverage job judges every other crate's lines
WITHOUT = ("crates/wire/src/", "crates/node/src/", "crates/cluster/src/", "crates/tenancy/src/", "clients/rust/src/")
DECLARATIONS = {"crates/cluster/src/lib.rs", "crates/node/src/lib.rs", "crates/storage/src/lib.rs", "crates/wire/src/lib.rs"}


def hits(lcov):
    """path suffix -> {line: hit count}"""
    out, cur = {}, None
    # (shards' reports cat'ed: llvm-cov ends each with no newline after its `end_of_record`)
    for ln in open(lcov).read().replace("end_of_recordSF:", "end_of_record\nSF:").splitlines():
        if ln.startswith("SF:"):
            cur = out.setdefault(ln[3:].strip(), {})
        elif ln.startswith("DA:") and cur is not None:
            n, c = ln[3:].split(",")[:2]
            cur[int(n)] = cur.get(int(n), 0) + int(c)
    return out


def added(base):
    """path -> added line numbers in the head version, less those of new files that git finds
    moved byte for byte from anywhere in the diff (a file split)"""
    # (the moved lines in a color of their own; the rest of the diff's colors are stripped.
    # histogram, not git's default: once a file loses most of its lines, Myers aligns what is
    # left wrong and shows lines no one touched as removed and added again)
    colors = ["color.diff.new=green", "color.diff.newMoved=blue", "color.diff.newMovedAlternative=blue"]
    diff = subprocess.run(
        ["git", *sum((["-c", c] for c in colors), []), "diff", "-U0", "--diff-algorithm=histogram", "--color=always",
         "--color-moved=blocks", "--color-moved-ws=no",
         f"{base}...", "--", *[g + "*.rs" for g in GATED], *NOT_GATED],
        check=True, capture_output=True, text=True,
    ).stdout
    # Only in a file the diff creates: a line moved within a file is a change of order.
    # Limitation: the moved line's source is not checked, so test or exempt code moved into a new
    # production file passes ungated; read the source when a split moves such code.
    hunks, path, at, new, hunk = [], None, 0, False, None
    for raw in diff.splitlines():
        ln = re.sub(r"\x1b\[[0-9;]*m", "", raw)
        if ln.startswith("diff --git "):
            new, hunk = False, None
        elif ln.startswith("new file mode") and hunk is None:
            new = True
        elif ln.startswith("+++ ") and hunk is None:
            path = None if ln == "+++ /dev/null" else ln[6:]
        elif ln.startswith("@@") and path:
            at = int(re.match(r"@@ -\S+ \+(\d+)", ln)[1])
            hunk = (path, [], [])
            hunks.append(hunk)
        elif ln.startswith("-") and hunk:
            hunk[1].append(ln[1:])
        elif ln.startswith("+") and hunk:
            hunk[2].append((at, ln[1:], new and raw.startswith("\x1b[34m+")))
            at += 1
    # A hunk the monorepo's rename made (scripts/rename-precog.sh), rustfmt's reflow of it
    # included, is no change: its removed lines renamed are its added ones but for whitespace.
    removed = [l for h in hunks for l in h[1]]
    # (a tree without the rename's script, a public export, had no rename: nothing is one)
    renamed = subprocess.run([RENAME, "--filter"], input="".join(l + "\n" for l in removed), check=True,
                             capture_output=True, text=True).stdout.splitlines() if removed and os.path.exists(RENAME) else removed
    # (rustfmt's vertical layout ends a list with a comma, at a line's end before its closing bracket)
    bare = lambda ls: re.sub(r"\s", "", re.sub(r",[ \t]*\n(?=\s*[)\]}])", "\n", "\n".join(ls)))
    out, i = {}, 0
    for path, minus, plus in hunks:
        was, i = renamed[i:i + len(minus)], i + len(minus)
        if minus and was != minus and bare(was) == bare(t for _, t, _ in plus):
            continue
        for n, _, moved in plus:
            if not moved:
                out.setdefault(path, []).append(n)
    return out


def test_module(path):
    """Whether the file is a module its parent declares under a test cfg (`mod x;`, moved out)."""
    d, name = os.path.split(path[:-3])
    if name == "mod":
        d, name = os.path.split(d)
    for parent in (d + ".rs", d + "/mod.rs", d + "/lib.rs", d + "/main.rs"):
        if os.path.exists(parent) and re.search(
            r"^#\[cfg\((?:test\)|all\(test,).*\n(?:\s*(?:#\[|//).*\n)*(?:pub(?:\([^)]*\))?\s+)?mod "
            + name + r";", open(parent).read(), re.M):
            return True
    return False


def test_lines(path):
    """The lines belonging to top-level test and proof items."""
    src = open(path).read().splitlines()
    out, i = set(), 0
    while i < len(src):
        if not re.match(r"#\[cfg\((?:(?:test|kani)\)\]|all\(test,)", src[i]):
            i += 1
            continue
        # the item it marks: the next line that is not an attribute, a comment or blank
        j = i + 1
        while j < len(src) and re.match(r"\s*(#\[|//|$)", src[j]):
            j += 1
        if j < len(src) and re.fullmatch(r"(?:pub(?:\([^)]*\))?\s+)?mod \w+ \{\s*(?://.*)?", src[j]):
            # Rustfmt indents the module body. Count neither braces in its literals nor
            # later top-level items as part of the module if its boundary is ambiguous.
            k = j + 1
            while k < len(src) and (not src[k] or src[k][0].isspace()):
                k += 1
            if k < len(src) and re.fullmatch(r"\}\s*(?://.*)?", src[k]):
                out.update(range(i + 1, k + 2))
                i = k + 1
            else:
                i = j + 1
            continue
        depth, k = 0, j
        while k < len(src):
            depth += src[k].count("{") - src[k].count("}")
            if depth <= 0 and re.search(r"[;}]\s*$", src[k]):
                break
            k += 1
        out.update(range(i + 1, k + 2))
        i = k + 1
    return out


def main():
    lcov, base = sys.argv[1], sys.argv[2]
    without = sys.argv[4] if sys.argv[3:4] == ["--without"] else None
    cov = hits(lcov)
    missed, unrecorded, gated = [], [], 0
    for path, lines in sorted(added(base).items()):
        if (any(path.startswith(e) for e in EXEMPT) or "/src/bin/" in path) or (without and not path.startswith(WITHOUT)) or test_module(path):
            continue
        da = next((v for k, v in cov.items() if k.endswith("/" + path) or k == path), None)
        tests = test_lines(path)
        src = open(path).read().splitlines()
        code = [n for n in lines if n not in tests and not re.fullmatch(r"[\s})\];,]*|\s*//.*", src[n - 1])]
        if da is None:
            left_out = without and f'#![cfg(feature = "{without}")]' in src
            # (a file of declarations only, any crate's: modules, uses and their attributes)
            decl = all(re.fullmatch(r"\s*(#!?\[.*\]|(pub(\([a-z]+\))? )?(mod|use) .*;)\s*", src[n - 1]) for n in code)
            if code and path not in DECLARATIONS and not decl and not left_out:
                unrecorded.append(path)
            continue
        for n in code:
            if n not in da:
                continue
            gated += 1
            if da[n] == 0:
                missed.append(f"{path}:{n}: {src[n - 1].strip()}")
    print(f"formal coverage: {gated - len(missed)}/{gated} changed executable lines run by a formal check")
    if unrecorded:
        print(f"no coverage record in {lcov} for these changed files (no data, or its paths are not"
              " the repository's; a file of declarations only goes in DECLARATIONS):")
        print("\n".join("  " + p for p in unrecorded))
        sys.exit(1)
    if missed:
        print("not run by any property or model test (see AGENTS.md, Formal verification):")
        print("\n".join("  " + m for m in missed))
        sys.exit(1)


def test():
    """The gate on a repository of its own: what it must refuse, and what it must pass."""
    me = os.path.abspath(__file__)
    code = "pub fn f(x: u64) -> u64 {\n    let y = x + 1;\n    y * 2\n}\n"
    tests = "\n#[cfg(test)]\nmod tests {\n    #[test]\n    fn t() {}\n}\n"
    moved = "fn g(values: &[u64]) -> u64 {\n    let total: u64 = values.iter().sum();\n    total * 3\n}\n"
    lcov_a = "SF:{root}/crates/cluster/src/a.rs\nDA:1,{n}\nDA:2,{n}\nDA:3,{n}\nend_of_record\n"
    cases = [
        # (what, {path: head content}, lcov, passes)
        ("no coverage data at all", {"crates/cluster/src/a.rs": code}, "", False),
        ("a record of another file only", {"crates/cluster/src/a.rs": code},
         "SF:{root}/crates/cluster/src/b.rs\nDA:1,1\nend_of_record\n", False),
        ("a record under a path that is not the file's", {"crates/cluster/src/a.rs": code},
         "SF:{root}/crates/cluster/src/a.rs.orig\nDA:1,1\nDA:2,1\nDA:3,1\nend_of_record\n", False),
        ("a documentation change", {"the design notes": "words\n"}, "", True),
        # (the crates gated are every crate's src/, so one an export does not hold is not named here)
        ("a protocol model's source, not gated", {"crates/models/src/x.rs": code}, "", True),
        ("a private protocol model's source, not gated", {"crates/models-private/src/x.rs": code}, "", True),
        ("a crate no list names, gated", {"crates/newcrate/src/x.rs": code}, "", False),
        ("a binary's main, of any crate, exempt", {"crates/newcrate/src/bin/x.rs": code}, "", True),
        ("a change to tests only, of a file with no record", {"crates/cluster/src/c.rs": tests}, "", True),
        ("a declarations-only file, exempt", {"crates/cluster/src/lib.rs": "pub mod a;\npub mod b;\n"}, "", True),
        ("any crate's file of declarations only (modules, uses, docs), exempt",
         {"crates/newcrate/src/lib.rs": "//! x\n\n#[cfg(test)]\nmod t;\npub mod a;\npub use a::B;\n"}, "", True),
        ("every changed line run", {"crates/cluster/src/a.rs": code}, lcov_a.replace("{n}", "1"), True),
        ("a changed line not run", {"crates/cluster/src/a.rs": code}, lcov_a.replace("{n}", "0"), False),
        # a test-only item above the code: the code after it is still gated (it was not, and
        # most of archive.rs went unchecked behind a `#[cfg(test)] const`)
        ("code after a test-only item, not run",
         {"crates/cluster/src/a.rs": "#[cfg(test)]\nconst T: u8 = 1;\n" + code},
         "SF:{root}/crates/cluster/src/a.rs\nDA:3,0\nDA:4,0\nDA:5,0\nend_of_record\n", False),
        ("a test-only item's own lines, not run",
         {"crates/cluster/src/a.rs": code + "#[cfg(test)]\nfn helper() {\n    let _ = 1;\n}\n"},
         lcov_a.replace("{n}", "1") .replace("end_of_record", "DA:6,0\nDA:7,0\nend_of_record"), True),
        ("production code after an inline test module, not run",
         {"crates/cluster/src/a.rs": tests + code},
         "SF:{root}/crates/cluster/src/a.rs\nDA:7,0\nDA:8,0\nDA:9,0\nend_of_record\n", False),
        ("production code after an external proof module, not run",
         {"crates/cluster/src/a.rs": "#[cfg(kani)]\nmod proofs;\n" + code},
         "SF:{root}/crates/cluster/src/a.rs\nDA:3,0\nDA:4,0\nDA:5,0\nend_of_record\n", False),
        ("production code after a module with a brace in a literal, not run",
         {"crates/cluster/src/a.rs": '#[cfg(test)]\nmod tests {\n    fn helper() { println!("{{"); }\n}\n' + code},
         "SF:{root}/crates/cluster/src/a.rs\nDA:5,0\nDA:6,0\nDA:7,0\nend_of_record\n", False),
        ("a test helper is exempt when production code follows it",
         {"crates/cluster/src/a.rs": "#[cfg(test)]\nmod tests {\n    fn helper() {}\n}\n" + code},
         "SF:{root}/crates/cluster/src/a.rs\nDA:3,0\nDA:5,1\nDA:6,1\nDA:7,1\nend_of_record\n", True),
        ("a module requiring test and another cfg is exempt",
         {"crates/storage/src/a.rs": '#[cfg(all(test, shuttle))]\nmod model_shuttle {\n    fn t() {}\n}\n'},
         "", True),
        # (a test module moved out of its file is test code, as it was inline)
        ("an out-of-line module its parent declares under cfg(test), no record",
         {"crates/node/src/a.rs": "#[cfg(test)]\nmod props_x;\n", "crates/node/src/a/props_x.rs": code}, "", True),
        ("an out-of-line module its parent declares under cfg(all(test, ..)), no record",
         {"crates/node/src/a.rs": "#[cfg(all(test, shuttle))]\n/// x\nmod model_y;\n",
          "crates/node/src/a/model_y.rs": code}, "", True),
        ("an out-of-line module its parent declares with no cfg, no record",
         {"crates/node/src/a.rs": "mod b;\n", "crates/node/src/a/b.rs": code}, "", False),
        # a line moved whole from one file to another is not a changed line; one changed on the
        # way is
        ("code moved unchanged to another file, not run",
         {"crates/node/src/a.rs": (code + moved, code), "crates/node/src/b.rs": moved},
         "SF:{root}/crates/node/src/b.rs\nDA:1,0\nDA:2,0\nDA:3,0\nDA:4,0\nend_of_record\n"
         "SF:{root}/crates/node/src/a.rs\nDA:1,1\nend_of_record\n", True),
        ("code moved to another file and re-indented there, not run",
         {"crates/node/src/a.rs": (code + moved, code),
          "crates/node/src/b.rs": "mod m {\n" + "".join("    " + l + "\n" for l in moved.splitlines()) + "}\n"},
         "SF:{root}/crates/node/src/b.rs\nDA:2,0\nDA:3,0\nDA:4,0\nDA:5,0\nend_of_record\n"
         "SF:{root}/crates/node/src/a.rs\nDA:1,1\nend_of_record\n", False),
        ("code moved to another file with whitespace changed inside a line, not run",
         {"crates/node/src/a.rs": (code + moved, code),
          "crates/node/src/b.rs": moved.replace("values.iter().sum();", "values.iter().sum() ;")},
         "SF:{root}/crates/node/src/b.rs\nDA:1,0\nDA:2,0\nDA:3,0\nDA:4,0\nend_of_record\n"
         "SF:{root}/crates/node/src/a.rs\nDA:1,1\nend_of_record\n", False),
        # (but a line moved within a file is a change of order, which is behaviour: found in review)
        ("a line moved within its function, not run",
         {"crates/node/src/a.rs": ("fn h(s: &mut Store) {\n    s.check_fence_or_refuse(7);\n    let out = s.write_batch_durably(7);\n}\n",
                                   "fn h(s: &mut Store) {\n    let out = s.write_batch_durably(7);\n    s.check_fence_or_refuse(7);\n}\n")},
         "SF:{root}/crates/node/src/a.rs\nDA:1,0\nDA:2,0\nDA:3,0\nend_of_record\n", False),
        ("code moved to another file and changed there, not run",
         {"crates/node/src/a.rs": (code + moved, code),
          "crates/node/src/b.rs": moved.replace("fn g", "pub(super) fn g")},
         "SF:{root}/crates/node/src/b.rs\nDA:1,0\nDA:2,0\nDA:3,0\nDA:4,0\nend_of_record\n"
         "SF:{root}/crates/node/src/a.rs\nDA:1,1\nend_of_record\n", False),
        # a build without a feature (Leader0's, the design notes §6.2) compiles no file gated
        # whole on it: no record is expected of one, but only of a build said to be without it
        ("a file gated whole on a feature the build is without, no record",
         {"crates/node/src/x.rs": '//! x\n#![cfg(feature = "demo")]\n' + code}, "", True, ["--without", "demo"]),
        ("a file gated whole on a feature, no record, from a build not said to be without it",
         {"crates/node/src/x.rs": '//! x\n#![cfg(feature = "demo")]\n' + code}, "", False),
        ("a file gated whole on another feature than the one the build is without, no record",
         {"crates/node/src/x.rs": '#![cfg(feature = "sim")]\n' + code}, "", False, ["--without", "demo"]),
        # (a licence header added to a file is a comment: no line of it runs, and a file moved whole has no record)
        ("a file whose only change is a comment, no record",
         {"crates/node/src/x.rs": ("fn g() {}\n", "// SPDX-License-Identifier: x\nfn g() {}\n")}, "", True),
        # (that build is of the four crates only; the main job judges the others)
        ("a crate the build without a feature does not hold, no record",
         {"crates/gateway/src/x.rs": code}, "", True, ["--without", "demo"]),
        ("a crate the build without a feature does not hold, no record, from the main build",
         {"crates/gateway/src/x.rs": code}, "", False),
        # a line the monorepo's rename changed only (scripts/rename-precog.sh, and rustfmt's reflow
        # of it) is not a changed line; one changed besides is
        ("a line the rename changed only, not run",
         {"crates/node/src/a.rs": ("pub fn f() -> u64 {\n    precog_x::y()\n}\n", "pub fn f() -> u64 {\n    leader0_x::y()\n}\n")},
         "SF:{root}/crates/node/src/a.rs\nDA:1,0\nDA:2,0\nend_of_record\n", True),
        ("a line the rename changed and rustfmt reflowed, not run",
         {"crates/node/src/a.rs": ("fn f() {\n    let a = precog_x::y(aaa, bbb);\n}\n",
                                   "fn f() {\n    let a =\n        leader0_x::y(aaa, bbb);\n}\n")},
         "SF:{root}/crates/node/src/a.rs\nDA:1,0\nDA:2,0\nDA:3,0\nend_of_record\n", True),
        ("a line the rename changed and rustfmt laid out vertically, a trailing comma added, not run",
         {"crates/node/src/a.rs": ("fn f() {\n    let v = vec![\"precog-node\", \"class\"];\n}\n",
                                   "fn f() {\n    let v = vec![\n        \"leader0-node\",\n        \"class\",\n    ];\n}\n")},
         "SF:{root}/crates/node/src/a.rs\nDA:1,0\nDA:2,0\nDA:3,0\nDA:4,0\nDA:5,0\nend_of_record\n", True),
        ("a comma added besides the rename, not run",
         {"crates/node/src/a.rs": ("fn f() {\n    let v = (precog_x::y());\n}\n", "fn f() {\n    let v = (leader0_x::y(),);\n}\n")},
         "SF:{root}/crates/node/src/a.rs\nDA:1,0\nDA:2,0\nend_of_record\n", False),
        ("a line the rename changed and an edit too, not run",
         {"crates/node/src/a.rs": ("pub fn f() -> u64 {\n    precog_x::y()\n}\n", "pub fn f() -> u64 {\n    leader0_x::z()\n}\n")},
         "SF:{root}/crates/node/src/a.rs\nDA:1,0\nDA:2,0\nend_of_record\n", False),
        ("a line whose whitespace alone changed, not run",
         {"crates/node/src/a.rs": ("fn f() {\n    let a = y(aaa, bbb);\n}\n", "fn f() {\n    let a =\n        y(aaa, bbb);\n}\n")},
         "SF:{root}/crates/node/src/a.rs\nDA:1,0\nDA:2,0\nDA:3,0\nend_of_record\n", False),
        # (the formal-coverage job cats the shards' reports, and llvm-cov ends one with no
        # newline: the next shard's first record, clients/codec/src/lib.rs, went unread)
        ("every changed line run in the second of two shards' reports, cat'ed",
         {"crates/cluster/src/a.rs": code},
         lcov_a.replace("{n}", "0") + "SF:{root}/crates/cluster/src/b.rs\nDA:1,1\nend_of_record"
         + lcov_a.replace("{n}", "1").rstrip("\n"), True),
    ]
    if not os.path.exists(RENAME):
        # (a tree without the rename's script: a line the rename changed is a changed line there)
        cases = [c for c in cases if not ("rename changed" in c[0] and c[3])]
    failed = 0
    for what, files, lcov, passes, *args in cases:
        with tempfile.TemporaryDirectory() as root:
            git = lambda *a: subprocess.run(["git", *a], cwd=root, check=True, capture_output=True)
            git("init", "-q", "-b", "main")
            # (a file given as (base, head) is in both commits)
            for path, text in files.items():
                if isinstance(text, tuple):
                    os.makedirs(os.path.dirname(os.path.join(root, path)), exist_ok=True)
                    open(os.path.join(root, path), "w").write(text[0])
                    files[path] = text[1]
            git("add", "-A")
            git("-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "--allow-empty", "-m", "base")
            git("checkout", "-q", "-b", "head")
            for path, text in files.items():
                os.makedirs(os.path.dirname(os.path.join(root, path)), exist_ok=True)
                open(os.path.join(root, path), "w").write(text)
            git("add", "-A")
            git("-c", "user.name=t", "-c", "user.email=t@t", "commit", "-q", "-m", "head")
            open(os.path.join(root, "formal.lcov"), "w").write(lcov.replace("{root}", root))
            r = subprocess.run([sys.executable, me, "formal.lcov", "main", *(args[0] if args else [])], cwd=root,
                               capture_output=True, text=True)
            if (r.returncode == 0) != passes:
                failed += 1
                want = "pass" if passes else "fail"
                print(f"FAIL: {what}: expected the gate to {want}, got exit {r.returncode}:\n{r.stdout}{r.stderr}")
    if failed:
        sys.exit(1)
    print(f"scripts/formal-gate.py: test ok ({len(cases)} cases)")


if __name__ == "__main__":
    test() if sys.argv[1:] == ["test"] else main()
