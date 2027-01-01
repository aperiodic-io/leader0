#!/usr/bin/env python3
"""The acceptance scenarios as CI's `acceptance` jobs run them: the binaries each suite needs, then
its scenarios, one suite after another (they share a machine's ports and its disk).

usage: scripts/acceptance.py [node|cluster|agents]...   # whole suites; all three with none named
       scripts/acceptance.py <file.feature>...          # those files, in every suite that runs them
       scripts/acceptance.py reached <a...b>            # the feature files that a change reaches
       scripts/acceptance.py test                       # its own check
`--build` first builds, and runs nothing.

What a change reaches is a guess by name, for a run before CI's, which runs them all: the feature
files it changes, those that share a word (their name's, or a tag's) with a source file it changes
(`crates/node/src/node/delete.rs`: delete.feature), and the SMOKE ones for any crate of a node.
A change under every scenario (the wire crate, the Rust SDK) reaches them all.
"""
import hashlib
import os
import re
import subprocess
import sys
from pathlib import Path

CORE, AGENTS = "crates/acceptance/features/", "crates/acceptance-agents/features/"
SKIP = "not @nightly and not @stress and not @memory and not @disk"
# suite: its features, its package, then each run: the node's binary, the scenarios' tags
SUITES = {
    "node": (CORE, "leader0-acceptance", [("leader0-node-single", f"(@community or @node) and not @community_build and {SKIP}")]),
    "cluster": (CORE, "leader0-acceptance", [("leader0-node", f"(@core or @cluster) and not @node and {SKIP}")]),
    "agents": (AGENTS, "leader0-acceptance-agents", [
        ("leader0-node-single-agents", "not @nightly and not @cluster"),
        ("leader0-node", "@cluster and not @nightly"),
    ]),
}
BUILDS = {
    "node": ["-p", "leader0-node", "--features", "enterprise,export,test-util", "--bin", "leader0-node-single", "-p", "leader0-export", "--features", "leader0-export/export", "--bin", "leader0-export-compactor"],
    "cluster": ["-p", "leader0-cell", "--bin", "leader0-node", "-p", "leader0-node", "--features", "leader0-node/export,leader0-cell/test-util,leader0-export/export", "-p", "leader0-export", "--bin", "leader0-export-compactor"],
    "agents": ["-p", "leader0-node-agents", "--bin", "leader0-node-single-agents", "-p", "leader0-node", "--features", "leader0-node/enterprise,leader0-node/export,leader0-node/test-util", "--bin", "leader0-node-single", "-p", "leader0-cell", "--features", "leader0-cell/test-util", "--bin", "leader0-node"],
}
SMOKE = [CORE + "single-node.feature", CORE + "core-cluster.feature"]
NODES = ("crates/cell/", "crates/storage/", "crates/node/", "crates/export/", "crates/wire/", "crates/object/", "crates/acceptance/")
# Under every scenario, so a change of one reaches them all: what the steps and the nodes talk by
UNDER = ("crates/wire/src/", "clients/rust/src/")
# (words of a path that say nothing of what it does)
PLAIN = {"cell", "src", "crates", "clients", "tests", "acceptance", "features", "node", "cluster", "leader0", "lib", "mod", "main", "model", "props", "test", "one", "single", "core", "community", "large", "stress", "nightly", "fault"}
# What the agents' scenarios import, pinned and hashed whole: they run the SDKs and other tools'
# clients against the gateway (the OpenTelemetry SDK, what docs/QUERY-TRACES.md's examples import,
# the A2A SDK, the OpenAI and Claude Agent SDKs, LangGraph, and docs/OTLP.md's LangSmith and
# OpenInference)
PIP = ["opentelemetry-sdk==1.45.3", "opentelemetry-exporter-otlp-proto-http==1.45.3", "polars==2.2.0", "deltalake==1.7.0", "pyarrow==27.0.0"]
HASHED = [f"crates/acceptance-agents/tests/acceptance/{r}-requirements.txt" for r in ("a2a", "agents", "otlp", "langgraph")]


def sh(*args, **env):
    print("+", *args, flush=True)
    return subprocess.run(args, env={**os.environ, **env}).returncode


def must(*args, **env):
    if sh(*args, **env):
        sys.exit(f"scripts/acceptance.py: failed: {' '.join(args)}")


def words(name):
    """The words of a file's name or a tag, a plural as its singular."""
    return {w.removesuffix("s") for w in re.split(r"[^a-z0-9]+", name.lower()) if w} - PLAIN - {p.removesuffix("s") for p in PLAIN}


def reached(changed, features):
    """The files of `features` (path: text) that a change of the files `changed` reaches."""
    out = {f for f in changed if f in features}
    source = [f for f in changed if f.endswith((".rs", ".py")) and f.startswith(("crates/", "clients/rust"))]
    source = [f for f in source if not f.startswith(("crates/models/", "crates/bench/"))]
    if any(f.startswith(UNDER) for f in source):
        return sorted(features)
    said = set().union(*(words(re.sub(r"\.\w+$", "", "/".join(f.split("/")[2:]))) for f in source))
    said |= set().union(*(words(f.split("/")[1]) for f in source))
    for f, text in features.items():
        tags = " ".join(t for line in text.splitlines() if line.strip().startswith("@") for t in line.split())
        if said & words(Path(f).stem) or said & {t.removesuffix("s") for t in re.findall(r"@([a-z0-9_]+)(?![\w-])", tags)} - PLAIN:
            out.add(f)
    if any(f.startswith(NODES) for f in source):
        out |= {f for f in SMOKE if f in features}
    return sorted(out)


def tracked():
    files = subprocess.run(["git", "ls-files", f"{CORE}*.feature", f"{AGENTS}*.feature"], check=True, capture_output=True, text=True).stdout.split()
    return {f: open(f).read() for f in files}


def python():
    """A virtual environment of what the agents' scenarios import, kept by the pins' hash."""
    pins = hashlib.sha256(" ".join(PIP).encode() + b"".join(Path(r).read_bytes() for r in HASHED)).hexdigest()[:12]
    venv = Path(os.environ.get("RUNNER_TEMP") or Path.home() / ".cache/leader0") / f"agents-{pins}"
    if not (venv / "done").exists():
        must("python3", "-m", "venv", str(venv))
        pip = [str(venv / "bin/python3"), "-m", "pip", "install", "-q"]
        must(*pip, *PIP)
        for r in HASHED:
            must(*pip, "--require-hashes", "-r", r)
        (venv / "done").touch()
    return venv / "bin"


def build(suites):
    """In ci.yml's order (each `cargo build` leaves the binaries of the one before it)."""
    must("cargo", "build", "--locked")
    for s in suites:
        if s in BUILDS:
            must("cargo", "build", "--locked", *BUILDS[s])
    for p in dict.fromkeys(SUITES[s][1] for s in suites):
        must("cargo", "test", "--locked", "-p", p, "--test", "acceptance", "--no-run")
    # (always: one built from older sources answers otherwise; cargo does nothing when fresh)
    must("cargo", "build", "--release", "--locked", "--manifest-path", "crates/acceptance/s3-server/Cargo.toml", "--target-dir", "target/s3-server")
    must("cp", "target/s3-server/release/packs-s3-server", "target/debug/")


def tags(expression, features):
    """Whether a file holds a scenario of the tags: an estimate by the file's words, of its own
    tags alone (`fail_on_skipped` says nothing of a run of no scenario)."""
    wanted = re.findall(r"(?<!not )@(\w+)", expression.split(" and ")[0])
    return [f for f in features if not wanted or expression.startswith("not") or any(re.search(rf"@{t}\b", open(f).read()) for t in wanted)]


def run(suite, files):
    """The suite's scenarios, of `files` alone if there are any: what failed."""
    features, package, runs = SUITES[suite]
    env = {"LEADER0_ACCEPTANCE_PORT_BASE": os.environ.get("LEADER0_ACCEPTANCE_PORT_BASE", "16100")}
    debug = Path("target/debug").resolve()
    env["LEADER0_GATEWAY_BIN"] = str(debug / "leader0-gateway-community")
    if suite != "agents":
        del env["LEADER0_GATEWAY_BIN"]
    path = [os.environ["PATH"], os.environ.get("DUCKDB_DIR", str(Path.home() / ".local/bin"))]
    must("scripts/duckdb.sh")
    if suite == "agents":
        must("clients/codec/build.sh")
        path.insert(0, str(python()))
    env["PATH"] = ":".join(path)
    failed = []
    for node, expression in runs:
        some = tags(expression, files)
        if files and not some:
            continue
        # (the glob is of the package's directory, where cargo runs its tests)
        at = features.split("/", 2)[2]
        pick = ["--input", at + "{" + ",".join(f.removeprefix(features) for f in some) + "}"] if some else []
        if sh("cargo", "test", "--locked", "-p", package, "--test", "acceptance", "--", "--tags", expression, *pick, LEADER0_NODE_BIN=str(debug / node), **env):
            failed.append(f"{suite} ({node})")
    return failed


def main(args):
    if args[:1] == ["reached"]:
        changed = subprocess.run(["git", "diff", "--name-only", "--no-renames", args[1]], check=True, capture_output=True, text=True).stdout.split()
        print(*reached(changed, tracked()), sep="\n")
        return
    if args == ["test"]:
        return test()
    only_build = "--build" in args
    args = [a for a in args if a != "--build"]
    files = [a for a in args if a.endswith(".feature")]
    bad = [a for a in args if a not in SUITES and not (a.endswith(".feature") and Path(a).exists() and a.startswith((CORE, AGENTS)))]
    if bad or files and len(files) != len(args):
        sys.exit(f"scripts/acceptance.py: no such suite or feature file (from the repository's root): {bad or args}\n\n{__doc__}")
    suites = args if args and not files else [s for s, (at, _, _) in SUITES.items() if not files or any(f.startswith(at) for f in files)]
    build(suites)
    if only_build:
        return
    failed = [x for s in suites for x in run(s, [f for f in files if f.startswith(SUITES[s][0])])]
    if failed:
        sys.exit(f"scripts/acceptance.py: failed: {', '.join(failed)}")
    print("scripts/acceptance.py: ok")


def test():
    f = {CORE + "delete.feature": "@delete\nFeature: x\n", CORE + "owned.feature": "@owned\n", CORE + "moves.feature": "@mesh\n",
         CORE + "single-node.feature": "", AGENTS + "delete.feature": "", AGENTS + "otlp.feature": "@otlp\n"}
    names = lambda *c: [x.removeprefix("crates/") for x in reached(c, f)]
    c, a = CORE.removeprefix("crates/"), AGENTS.removeprefix("crates/")
    # a source file reaches the features of its name, in both suites, and a node's crate the smoke
    assert names("crates/node/src/node/delete.rs") == [a + "delete.feature", c + "delete.feature", c + "single-node.feature"], names("crates/node/src/node/delete.rs")
    # a crate's own name counts, a plural is its singular, and a tag is as good as a name
    assert names("crates/otlp/src/lib.rs") == [a + "otlp.feature"]
    assert names("crates/node/src/moves.rs") == [c + "moves.feature", c + "single-node.feature"]
    assert c + "moves.feature" in names("crates/acceptance/src/mesh/settled.rs")
    # every scenario goes through the wire's client and the Rust SDK, whatever its name says
    for under in ("crates/wire/src/client.rs", "clients/rust/src/consumer.rs"):
        assert reached([under], f) == sorted(f), reached([under], f)
    # a feature file reaches itself alone; documentation and the models nothing
    assert names(CORE + "owned.feature") == [c + "owned.feature"]
    assert names("docs/OWNED.md", "crates/models/src/owned.rs") == []
    # a suite's run of some files is of those that hold its tags
    assert tags(SUITES["node"][2][0][1], [CORE + "single-node.feature", CORE + "archive.feature"]) == [CORE + "single-node.feature"]
    assert len(tags(SUITES["agents"][2][0][1], [AGENTS + "otlp.feature"])) == 1
    # no suite is of a node's crate, so none builds the node it runs against: BUILDS does, for each
    assert set(BUILDS) == set(SUITES)
    # `leader0-node` is the engine's, and the single node beside the agents' is the build without them
    assert BUILDS["cluster"][1] == "leader0-cell" and "leader0-node-single" in BUILDS["agents"]
    # each suite builds every node its runs name, and `leader0-node` with the faults in each: the
    # last suite built leaves it for all of them
    for s, (_, _, runs) in SUITES.items():
        assert all(node in BUILDS[s] for node, _ in runs), s
        assert "leader0-cell" not in BUILDS[s] or "leader0-cell/test-util" in ",".join(BUILDS[s]).split(","), s
    # the power cuts run in both suites, and for a change of the log before CI's
    cuts = CORE + "lostwrites.feature"
    assert not any("not @lostwrites" in tags for s in SUITES.values() for _, tags in s[2])
    assert cuts in reached(["crates/storage/src/log.rs"], {cuts: Path(cuts).read_text()})
    print("scripts/acceptance.py: ok")


if __name__ == "__main__":
    # the checkout it is run in: scripts/train-check.sh's is not the script's own
    os.chdir(subprocess.run(["git", "rev-parse", "--show-toplevel"], check=True, capture_output=True, text=True).stdout.strip())
    main(sys.argv[1:])
