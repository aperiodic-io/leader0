#!/usr/bin/env python3
"""The workflows' `paths` (ci.yml, models.yml) leave no file of the repository unchecked: ci.yml
runs for every file that scripts/docs-only.sh does not call documentation, but the models' own
sources, which models.yml runs for, and the scripts that pr.yml alone runs; perf-gate.yml runs for every crate its binaries are built
from; release.yml's dry run is left out only for what no release ships; and a draft pull request
runs none of them but ci.yml's lint.

usage: scripts/ci-paths.py                 # checks every tracked file
       scripts/ci-paths.py test            # and its own check: a pattern that leaves a file out is caught
       scripts/ci-paths.py needs <range>   # the workflows that a change (a...b) must run
       scripts/ci-paths.py packages <range>  # the packages whose build holds a change
       scripts/ci-paths.py ci-scope <range>  # ci.yml's `test` and `fuzz` jobs: what a pull request reaches
       scripts/ci-paths.py since <sha>      # ci-scope of a push to main, of what changed since the last green run's head
       scripts/ci-paths.py starts-a-node <package>...  # those whose tests start a node process
       scripts/ci-paths.py inputs <package>  # a hash of what decides its proofs' result
       scripts/ci-paths.py released <range>  # true if a change (a...b) can change a release's artifacts
"""
import hashlib
import json
import os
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


def by_pr(file):
    """Whether pr.yml, which every change runs, is what checks a file: itself, or a script whose
    own check (`<script> test`) it runs."""
    pr = ".github/workflows/pr.yml"
    return file == pr or f"{file} test" in open(pr).read()


def unchecked(ci, models, files, more=()):
    """The files that no workflow runs for: not ci.yml or models.yml, nor, for what is the
    adapters' alone, one of `more`."""
    apart = ("apps/", "integrations/", "docs/integrations/")
    return [f for f in files if not is_docs(f) and not any(runs(w, f) for w in (ci, models, *(more if f.startswith(apart) else ()))) and not by_pr(f)]


# The adapters' workspace (apps/, docs/proposals/one-node-binary.md) and its workflows: apps.yml
# for its lint and unit tests, apps-acceptance.yml for its scenarios (apps/acceptance's too)
APPS = ("apps", "apps-acceptance")


def named(manifests):
    """The names of every dependency of any kind that the manifests (parsed) name: what is built
    from a Core crate of them, by `closure`, which ignores the others."""

    def walk(table):
        for name, value in table.items():
            if name in ("dependencies", "dev-dependencies", "build-dependencies"):
                for n, d in value.items():
                    yield d.get("package", n) if isinstance(d, dict) else n
            elif isinstance(value, dict):
                yield from walk(value)

    return sorted({n for m in manifests for n in walk(m)})


def unreached(patterns, names):
    """The directories of the Core crates built into `names` that the patterns leave out."""
    return [d for d in closure(names, optional=True) if not runs(patterns, d + "src/lib.rs")]


def apps_manifests():
    """The parsed manifests of the adapters' workspace, by path; none before it is there."""
    files = subprocess.run(["git", "ls-files", "apps/Cargo.toml", "apps/*/Cargo.toml"], check=True, capture_output=True, text=True).stdout.split()
    return {f: tomllib.load(open(f, "rb")) for f in files}


def present():
    """The adapters' workflows that there are."""
    return [w for w in APPS if os.path.exists(f".github/workflows/{w}.yml")]


def closure(roots, dev=(), optional=False):
    """The directories of the crates that a default-feature build of `roots` compiles (of `dev`'s
    too: their dev-dependencies; `optional`: with whatever features). A dependency has the features
    that those that name it ask for, too."""

    def on(features, asked):
        """The optional dependencies that the default feature and the ones `asked` for turn on."""
        todo, seen = ["default", *asked], set()
        while todo:
            f = todo.pop()
            if f not in seen:
                seen.add(f)
                todo += features.get(f, [])
        return {f.removeprefix("dep:").split("/")[0] for f in seen if "?/" not in f}

    # (every kind of table but dev-dependencies, a target's own too; a renamed dependency's `package`)
    def deps(manifest, dev, enabled):
        for name, table in manifest.items():
            if name == "target":
                for t in table.values():
                    yield from deps(t, dev, enabled)
            elif name in ("dependencies", "build-dependencies") or dev and name == "dev-dependencies":
                for n, d in table.items():
                    d = d if isinstance(d, dict) else {}
                    if optional or not d.get("optional") or n in enabled:
                        yield d.get("package", n), d.get("features", [])

    files = subprocess.run(["git", "ls-files", "crates/*/Cargo.toml", "clients/*/Cargo.toml"], check=True, capture_output=True, text=True).stdout.split()
    crates = {(m := tomllib.load(open(f, "rb")))["package"]["name"]: (f, m) for f in files}
    todo, seen = [(r, []) for r in roots], {}
    while todo:
        name, asked = todo.pop()
        if name in crates and (name not in seen or not seen[name] >= set(asked)):
            seen[name] = seen.get(name, set()) | set(asked)
            m = crates[name][1]
            todo += deps(m, name in dev, on(m.get("features", {}), seen[name]))
    return sorted(crates[name][0].removesuffix("Cargo.toml") for name in seen)


def measured():
    """The directories of the crates in the perf gate's binaries: leader0-node and leader0-bench,
    and leader0-storage's example, which its dev-dependencies are built for too."""
    return closure(["leader0-cell", "leader0-bench", "leader0-storage"], dev=["leader0-storage"])


def released(file):
    """Whether a change of `file` can change what release.yml's dry run builds: anything but
    documentation, jepsen, fuzz, bench, integrations, the other workflows, the scripts pr.yml
    checks and the sources of a crate no release ships. (Its manifest counts: the release builds at the workspace's root,
    where cargo unifies the features every member asks for.)"""
    if file.startswith("crates/") and not file.endswith("/Cargo.toml"):
        shipped = closure(["leader0-cell", "leader0-node", "leader0-wire", "leader0-client", "leader0-codec"])
        return any(file.startswith(d) for d in shipped)
    if file.startswith(".github/"):
        return file in (".github/workflows/release.yml", ".github/workflows/cut-release.yml")
    return not by_pr(file) and not file.startswith(("AGENTS.md", "CONTRIBUTING.md", "changelog.d/", "docs/", "spec/", "jepsen/", "fuzz/", "bench/", "integrations/"))


def changed(range):
    return subprocess.run(["git", "diff", "--name-only", "--no-renames", "-z", range], check=True, capture_output=True, text=True).stdout.split("\0")[:-1]


TESTKIT, ITS_NODE = "crates/testkit/", "leader0-cell"


def starts_a_node(names):
    """Those of the packages whose tests start a node process (crates/testkit), which is built from
    no dependency of theirs: cargo neither builds it for them nor tells that it changed."""
    return [n for n in names if TESTKIT in closure([n], dev=[n])]


# The files a crate compiles from outside its directory (`include!`), which its manifest does not say.
INCLUDED = {"leader0-codec": ["crates/wire/src/codec.rs"]}

# The crates that one gate of scripts/coverage-gate.sh counts together (its regexes' directories).
GATES = (
    ("crates/gateway/", "crates/otlp/", "crates/proxy/", "crates/durable/", "crates/agents/", "crates/router/"),
    ("crates/node/", "crates/export/"),
    ("crates/wire-agents/", "crates/node-agents/", "crates/export-agents/", "clients/rust-agents/"),
    ("crates/gateway-community/", "crates/cli/"),
)


def packages(files):
    """The packages to test for a change: those whose build, their tests' too, compiles a changed
    crate's directory; every one for what decides them all. (Not the models: models.yml's.)"""
    names = {}
    for f in subprocess.run(["git", "ls-files", "crates/*/Cargo.toml", "clients/*/Cargo.toml"], check=True, capture_output=True, text=True).stdout.split():
        if f.count("/") > 2:
            continue  # (the S3 stand-in, a workspace of its own)
        names[tomllib.load(open(f, "rb"))["package"]["name"]] = f.removesuffix("Cargo.toml")
    names.pop("leader0-models", None)
    if any(f in ("Cargo.toml", "Cargo.lock", "rust-toolchain.toml") or f.startswith(".config/") for f in files):
        return sorted(names)
    node = closure([ITS_NODE])
    built = {n: [*closure([n], dev=[n]), *(node if starts_a_node([n]) else []), *INCLUDED.get(n, [])] for n in names}
    hit = {n for n in names if any(f.startswith(d) for d in built[n] for f in files)}
    # (a coverage gate over several crates is judged on all their lines: a change of one runs the
    # tests of the others, or their lines would count as not run)
    for group in GATES:
        if any(f.startswith(group) for f in files):
            hit |= {n for n, d in names.items() if d.startswith(group)}
    return sorted(hit)


# What no crate's unit tests run, and no change to it can break one: the other jobs' and
# workflows' (fuzz, the SDKs, the adapters, benches, jepsen, the specs). Any other file that is
# neither documentation nor in a crate's directory is one the reach does not know.
APART = ("fuzz/", "jepsen/", "bench/", "integrations/", "changelog.d/", "spec/", "apps/", "docs/", "clients/go/", "clients/python/",
         "clients/typescript/", "clients/conformance/", "clients/fixtures/")
FUZZ = ("fuzz/Cargo.toml", "crates/cell/fuzz/Cargo.toml")


def crate_dirs():
    files = subprocess.run(["git", "ls-files", "crates/*/Cargo.toml", "clients/*/Cargo.toml"], check=True, capture_output=True, text=True).stdout.split()
    return [f.removesuffix("Cargo.toml") for f in files]


def reach(files):
    """What a change reaches in `test`: None for everything (a file that is no crate's, no
    documentation and none of APART's: Cargo.lock, the workspace's Cargo.toml, .github/, scripts/),
    else the packages whose build holds it, which may be none."""
    dirs = crate_dirs()
    if not all(is_docs(f) or f.startswith(APART) or any(f.startswith(d) for d in dirs) for f in files):
        return None
    return packages(files)


def fuzzed(files):
    """Whether a change reaches a fuzz target: fuzz/, a crate that one is built from (any feature),
    what decides every build. (The fuzz workspaces lock for themselves: not the root's Cargo.lock.)"""
    deps = closure(named([tomllib.load(open(m, "rb")) for m in FUZZ]), optional=True)
    top = ("fuzz/", "crates/cell/fuzz/", ".github/", ".config/", "Cargo.toml", "rust-toolchain.toml", "scripts/fuzz-targets.sh", "scripts/ci-paths.py")
    return any(f.startswith((*top, *deps)) for f in files)


# The SDKs' jobs (ci.yml's `clients`): each one's own directory, what they all read (the conformance
# corpus, the fixtures), and the crates whose binaries their tests start. The node, the
# one-node binary and the gateway are built for them: what those are built from, the wire crate
# among it, reaches all.
SDKS = {"typescript": ["clients/typescript/"], "python": ["clients/python/"], "go": ["clients/go/"]}
# (clients/codec/: the codec every SDK's ci.sh builds beside itself, clients/codec/build.sh)
SHARED = ["clients/conformance/", "clients/fixtures/", "clients/codec/"]
BUILT = ["leader0-cell", "leader0-node-agents", "leader0-gateway-community"]


def sdks(files):
    """The SDKs whose gate a change reaches (the root's Cargo.lock and toolchain, and the workflows, reach all)."""
    every = (*SHARED, *closure(BUILT, optional=True), ".github/", "Cargo.lock", "Cargo.toml", "rust-toolchain.toml", ".config/", "scripts/ci-paths.py")
    if any(f.startswith(every) for f in files):
        return sorted(SDKS)
    return sorted(k for k, d in SDKS.items() if any(f.startswith(tuple(d)) for f in files))


def ci_scope(files):
    """The lines for ci.yml's $GITHUB_OUTPUT: `mode` (all, some or none), the `cargo` arguments
    that select the packages, `packages`, whether `node` (the one without `enterprise`) is among
    them, and whether `fuzz` runs and which `clients` jobs do."""
    names = reach(files)
    mode = "all" if names is None else "some" if names else "none"
    cargo = "--workspace --exclude leader0-models" if names is None else " ".join(f"-p {n}" for n in names)
    return [f"mode={mode}", f"cargo={cargo}", f"packages={' '.join(names or [])}", f"node={str(names is None or 'leader0-node' in names).lower()}", f"fuzz={str(fuzzed(files)).lower()}",
            f"typescript={str('typescript' in (k := sdks(files))).lower()}", f"pygo={str('python' in k or 'go' in k).lower()}"]


# What runs when nothing says what changed: every package, every fuzz target, every SDK.
EVERYTHING = ["mode=all", "cargo=--workspace --exclude leader0-models", "packages=", "node=true", "fuzz=true", "typescript=true", "pygo=true"]


def since(base):
    """A push to main runs `fuzz` and the SDKs' jobs for what changed since `base`, the head of the
    last run of ci.yml on main that passed (whose own run held what changed before it, so nothing
    a run skipped is left unrun); everything where that head is unknown or not in the checkout."""
    known = base and subprocess.run(["git", "cat-file", "-e", f"{base}^{{commit}}"], capture_output=True).returncode == 0
    return ci_scope(changed(f"{base}..HEAD")) if known else EVERYTHING


def always_on_main(text):
    """The jobs of a workflow that run every target on a push to main, without asking what
    changed since the last green run."""
    return [j for j in ("fuzz", "clients") if re.search(rf"^  {j}:\n(?:(?:    .*)?\n)*?.*(?:echo fuzz=true|printf 'typescript=true)", text, re.M)]


def undrafted(text, light=()):
    """What a workflow runs for a draft that it should not: its jobs that neither ask whether the
    pull request is one nor need a job that does (but the `light` ones); and what it lacks to run
    whole once the draft is ready."""
    jobs = dict(re.findall(r"^  ([\w-]+):\n((?:(?:    .*)?\n|  +#.*\n)*)", text[text.index("\njobs:\n") :] + "\n", re.M))
    asks = {j for j, body in jobs.items() if re.search(r"^    if: .*!github\.event\.pull_request\.draft", body, re.M)}
    left = [j for j in jobs if j not in asks and j not in light]
    left = [j for j in left if not asks & set(re.findall(r"[\w-]+", (re.search(r"^    needs: (.*)", jobs[j], re.M) or ["", ""])[1]))]
    if "types: [opened, synchronize, reopened, ready_for_review]" not in text:
        left.append("types: ready_for_review")
    if "run-name: \"${{ github.event.pull_request.draft && 'draft: " not in text:
        left.append("run-name")
    # (a run of a draft that is run again would end the whole run of the same head, now ready)
    if not re.search(r"^  group: .*github\.event\.pull_request\.draft && '-draft'", text, re.M):
        left.append("concurrency: a draft's group")
    return left


def cached_reports(text):
    """The steps of a workflow that hand a shard's coverage report to the gates job through the
    cache, where another push's entries can evict it before `gates` runs (a report is an artifact,
    kept a day, which no cache's size limit evicts)."""
    return re.findall(r"actions/cache/(?:save|restore)@[^\n]*\n\s*(?:with: )?[^\n]*lcov-", text)


def locked(package, lock):
    """The entries of Cargo.lock that a package resolves to, its own among them."""
    entries = {}
    for p in lock["package"]:
        entries.setdefault(p["name"], []).append(p)
    todo, seen = [package], {}
    while todo:
        name, _, version = todo.pop().partition(" ")
        for p in entries[name]:
            if version.split(" ")[0] in ("", p["version"]) and (name, p["version"]) not in seen:
                seen[name, p["version"]] = p
                todo += p.get("dependencies", [])
    return [seen[k] for k in sorted(seen)]


def inputs(package):
    """What decides a deterministic check of a package's library (its Kani proofs): the sources of
    every crate that any build of it compiles (but their `tests/`), what it locks, the workspace's
    manifest but for its list of members, and the toolchain, as they are in HEAD. One hash: a
    check that passed on it passes on it again."""
    show = lambda f: tomllib.loads(subprocess.run(["git", "show", f"HEAD:{f}"], check=True, capture_output=True, text=True).stdout)
    what = [*closure([package], dev=[package], optional=True), "clients/fixtures/corpus.rs", "rust-toolchain.toml"]
    tree = subprocess.run(["git", "ls-tree", "-r", "HEAD", "--", *what], check=True, capture_output=True, text=True).stdout
    tree = [line for line in tree.splitlines() if not re.search(r"\t(crates|clients)/[^/]+/(tests|benches|examples)/", line)]
    manifest = show("Cargo.toml")
    manifest["workspace"].pop("members", None)
    return hashlib.sha256(json.dumps([tree, manifest, locked(package, show("Cargo.lock"))], sort_keys=True).encode()).hexdigest()[:16]


def unmeasured(perf):
    return [d for d in measured() if not runs(perf, d + "src/lib.rs")]


def main():
    if sys.argv[1:2] == ["needs"]:
        files = changed(sys.argv[2])
        print(*(w for w in ("ci", "models", "perf-gate", *present()) if any(runs(paths(w), f) for f in files)))
        return
    if sys.argv[1:2] == ["packages"]:
        print(*packages(changed(sys.argv[2])), sep="\n")
        return
    if sys.argv[1:2] == ["ci-scope"]:
        print(*ci_scope(changed(sys.argv[2])), sep="\n")
        return
    if sys.argv[1:2] == ["since"]:
        print(*since(sys.argv[2] if len(sys.argv) > 2 else ""), sep="\n")
        return
    if sys.argv[1:2] == ["starts-a-node"]:
        print(*starts_a_node(sys.argv[2:]), sep="\n")
        return
    if sys.argv[1:2] == ["inputs"]:
        print(inputs(sys.argv[2]))
        return
    if sys.argv[1:2] == ["released"]:
        print(str(any(map(released, changed(sys.argv[2])))).lower())
        return
    ci, models, perf = paths("ci"), paths("models"), paths("perf-gate")
    slow_apps = []
    files = subprocess.run(["git", "ls-files", "-z"], check=True, capture_output=True, text=True).stdout.split("\0")[:-1]
    left = unchecked(ci, models, files, [paths(w) for w in present()])
    # apps.yml runs for every Core crate an adapter depends on, apps-acceptance.yml for those and
    # every one apps/acceptance does
    manifests = apps_manifests()
    apart = {f: m for f, m in manifests.items() if not f.startswith("apps/acceptance/")}
    for w, of in (("apps", apart), ("apps-acceptance", manifests)):
        if of and w not in present():
            slow_apps.append(f"there is no {w}.yml for the adapters' workspace")
        elif of:
            slow_apps += [f"{d} is built into the adapters, and {w}.yml's paths leave it out" for d in unreached(paths(w), named(of.values()))]
    slow = unmeasured(perf)
    text = {w: open(f".github/workflows/{w}.yml").read() for w in ("ci", "models", "perf-gate", "release", *present())}
    drafts = [(w, j) for w, t in text.items() for j in undrafted(t, {"ci": ["lint"], "apps": ["lint"]}.get(w, ()))]
    idle = [f for f in files if is_docs(f) and runs(ci, f)]
    every = always_on_main(text["ci"])
    cached = cached_reports(text["ci"])
    if sys.argv[1:] == ["test"]:
        # a filter that leaves the storage crate out, and one with no exception for the pages the
        # config suite runs, are each found; both kinds of file are in the repository
        assert "crates/storage/src/log.rs" in unchecked(ci + ["!crates/storage/**"], models, files)
        assert any(f.startswith("docs/integrations/") for f in unchecked([p for p in ci if p != "docs/integrations/**"], models, files))
        assert "crates/models/src/wal.rs" in unchecked(ci, [], files)
        # a script that pr.yml alone runs, by its own check, needs no other workflow; one with no
        # check there, and one that ci.yml's jobs run, do
        assert not runs(ci, "scripts/train-check.sh") and "scripts/train-check.sh" not in unchecked(ci, models, files)
        assert not runs(ci, "scripts/tmpdir.sh") and "scripts/tmpdir.sh" not in unchecked(ci, models, files)
        assert runs(ci, "scripts/acceptance.py") and runs(ci, "scripts/formal-gate.py")
        # a change is tested by its crate and what is built from it, not by what is not
        assert {"leader0-storage", "leader0-node", "leader0-cell"} <= set(packages(["crates/storage/src/log.rs"]))
        assert "leader0-otlp" in packages(["crates/otlp/src/lib.rs"]) and "leader0-storage" not in packages(["crates/otlp/src/lib.rs"])
        # (and what its tests start as a process, though they link none of it)
        # (a product's through the feature it asks its gateway for)
        doors = ["leader0-agents", "leader0-durable", "leader0-gateway", "leader0-kafka", "leader0-otlp", "leader0-proxy", "leader0-router"]
        assert starts_a_node(doors) == doors and set(doors) <= set(packages(["crates/storage/src/log.rs"]))
        assert starts_a_node(["leader0-kafka", "leader0-client", "leader0-storage"]) == ["leader0-kafka"]
        # (a file another crate includes is that crate's too)
        assert {"leader0-codec", "leader0-wire"} <= set(packages(["crates/wire/src/codec.rs"]))
        assert "leader0-storage" in packages(["Cargo.lock"]) and "packs-s3-server" not in packages(["Cargo.lock"]) and packages(["docs/x.md", "crates/models/src/wal.rs"]) == []
        # what a pull request reaches in ci.yml's `test`: no package for documentation, a crate and
        # its dependents for its source, all for what decides them all or what is not known
        assert reach(["docs/x.md", "README.md", "changelog.d/a.md"]) == [] and ci_scope(["docs/x.md"])[0] == "mode=none"
        assert {"leader0-storage", "leader0-node", "leader0-cell"} <= set(reach(["crates/storage/src/log.rs"])) and "leader0-client" not in reach(["crates/otlp/src/lib.rs"]) and "leader0-storage" not in reach(["crates/otlp/src/lib.rs"])
        # a gate over several crates (coverage-gate.sh) runs the tests of all of them
        assert {"leader0-gateway", "leader0-otlp", "leader0-router", "leader0-durable"} <= set(reach(["crates/durable/src/lib.rs"]))
        assert {"leader0-node", "leader0-export"} <= set(reach(["crates/export/src/lib.rs"]))
        assert "leader0-kafka" not in reach(["crates/durable/src/lib.rs"])
        assert reach(["Cargo.lock"]) is None and reach(["Cargo.toml"]) is None and reach([".github/workflows/ci.yml"]) is None and reach(["scripts/x.sh"]) is None
        assert ci_scope(["Cargo.lock"])[:2] == ["mode=all", "cargo=--workspace --exclude leader0-models"]
        assert reach(["crates/models/src/wal.rs", "fuzz/Cargo.lock"]) == []
        assert "mode=some" in ci_scope(["crates/otlp/src/lib.rs"]) and "node=false" in ci_scope(["crates/otlp/src/lib.rs"])
        # fuzz: its own sources and what its targets are built from, not documentation or the SDKs
        assert fuzzed(["fuzz/fuzz_targets/frame.rs"]) and fuzzed(["crates/storage/src/log.rs"]) and fuzzed([".github/workflows/ci.yml"])
        assert not fuzzed(["docs/x.md", "clients/go/a.go", "crates/otlp/src/lib.rs", "Cargo.lock"])
        # the SDKs' jobs: none for documentation, one SDK for its directory, all for the wire crate
        assert sdks(["docs/x.md", "crates/models/src/wal.rs"]) == [] and sdks(["clients/python/a.py"]) == ["python"]
        assert sdks(["clients/go/a.go"]) == ["go"] and sdks(["crates/wire/src/lib.rs"]) == ["go", "python", "typescript"]
        assert sdks(["clients/conformance/follow.json"]) == ["go", "python", "typescript"] and sdks(["crates/router/src/lib.rs"]) == []
        # (the codec both SDKs' ci.sh build: clients/codec/build.sh)
        assert sdks(["clients/codec/src/lib.rs"]) == ["go", "python", "typescript"]
        assert "pygo=true" in ci_scope(["clients/go/a.go"]) and "typescript=false" in ci_scope(["clients/go/a.go"])
        assert runs(ci, "Cargo.toml") and not runs(ci, "README.md") and not runs(ci, "docs/x/y.png")
        assert unmeasured(perf + ["!crates/wire/**"]) == ["crates/wire/"]
        # the adapters' workspace (apps/): its workflows run for the Core crates its manifests
        # name, however they do, and for what those are built from
        manifests = [
            {"workspace": {"dependencies": {"wire": {"package": "leader0-wire", "path": "../crates/wire"}}}},
            {"dependencies": {"wire": {"workspace": True}, "serde": "1"}, "dev-dependencies": {"leader0-client": {"path": "../../clients/rust"}},
             "target": {"cfg(unix)": {"build-dependencies": {"leader0-codec": {"path": "../../clients/codec"}}}}},
        ]
        assert {"leader0-wire", "leader0-client", "leader0-codec"} <= set(named(manifests)) and "leader0-node" not in named(manifests)
        assert unreached(["**"], named(manifests)) == []
        assert unreached(["**", "!crates/wire/**"], named(manifests)) == ["crates/wire/"]
        # (a change of apps/ alone, or of what no other workflow runs, is checked by theirs)
        assert unchecked([], [], ["apps/gateway/src/lib.rs"]) == ["apps/gateway/src/lib.rs"]
        assert unchecked([], [], ["apps/gateway/src/lib.rs"], [["apps/**"]]) == []
        # (but no file of Core's: the adapters' workflows run none of its tests)
        assert unchecked([], [], ["crates/node/src/lib.rs"], [["**"]]) == ["crates/node/src/lib.rs"]
        # a proof's inputs hold the crates that only a feature builds in, and its own
        assert "crates/testkit/" in closure(["leader0-kafka"], dev=["leader0-kafka"], optional=True)
        assert {"crates/testkit/"} <= set(closure(["leader0-gateway"], optional=True)) > set(closure(["leader0-gateway"]))
        assert len({inputs(p) for p in ("leader0-storage", "leader0-node", "leader0-codec")}) == 3
        lock = {"package": [{"name": "a", "version": "1", "dependencies": ["b 2", "c"]}, {"name": "b", "version": "1"}, {"name": "b", "version": "2"},
                            {"name": "c", "version": "1", "dependencies": ["a"]}, {"name": "d", "version": "1"}]}
        assert [(p["name"], p["version"]) for p in locked("a", lock)] == [("a", "1"), ("b", "2"), ("c", "1")]
        # perf-gate.yml runs for what its binaries are built from, not for a crate's own tests (the
        # cell takes the Traces type from export-agents, and node-agents is built in till E7)
        assert all(runs(perf, f) for f in ("crates/cell/src/lib.rs", "crates/node-agents/src/lib.rs", "crates/bench/src/main.rs", "bench/perf-gate/gate.py"))
        assert not any(runs(perf, f) for f in ("crates/otlp/src/lib.rs", "crates/cell/tests/node.rs", "clients/codec/src/lib.rs"))
        # a job that does not ask whether the pull request is a draft is found, one that needs a
        # job that asks is not
        assert undrafted(text["ci"]) == ["lint"] and "gates" in text["ci"]
        assert undrafted(text["models"].replace("if: ${{ !github.event.pull_request.draft }}", "", 1)) == ["tests"]
        assert undrafted(text["perf-gate"].replace(", ready_for_review", "")) == ["types: ready_for_review"]
        # a push to main runs what changed since the last green run, and all where that is not known
        assert since("") == EVERYTHING and since("0" * 40) == EVERYTHING and since("HEAD")[0] == "mode=none" and "fuzz=false" in since("HEAD")
        assert always_on_main("  fuzz:\n    x: 1\n          else echo fuzz=true >> o\n") == ["fuzz"] and always_on_main("  fuzz:\n    x: 1\n  clients:\n          printf 'typescript=true\\n'") == ["clients"]
        # a shard's coverage report is not a cache entry
        assert cached_reports("uses: actions/cache/save@x # v4\n        with: { path: lcov-1, key: lcov-x }\n") and not cached_reports("uses: actions/upload-artifact@x\n  with: { name: lcov-1 }")
        # release.yml's dry run builds for what a release ships, not for the gateway's products
        assert all(map(released, ("crates/node/src/lib.rs", "crates/wire/src/lib.rs", "clients/python/ci.sh", "Cargo.lock", "Dockerfile", "scripts/release.sh", ".github/workflows/release.yml", "crates/gateway/Cargo.toml")))
        assert not any(map(released, ("crates/otlp/src/lib.rs", "crates/gateway/src/http.rs", "spec/README.md", "jepsen/run.sh", "scripts/train-check.sh", ".github/workflows/ci.yml", "changelog.d/a-change.md", "AGENTS.md", "CONTRIBUTING.md")))
    for d in slow:
        print(f"::error::{d} is built into the perf gate's binaries, and perf-gate.yml's paths leave it out")
    for what in slow_apps:
        print(f"::error::{what}")
    for f in left:
        print(f"::error file={f}::a change to {f} runs neither ci.yml nor models.yml, and it is no documentation, nor a script whose own check pr.yml runs")
    for f in idle:
        print(f"::error file={f}::{f} is documentation (scripts/docs-only.sh), and ci.yml runs for it")
    for w, j in drafts:
        print(f"::error::{w}.yml: `{j}`: a draft pull request runs ci.yml's lint alone, and everything once it is ready")
    # (merges come faster than runs end: a run of main that the next push ends never says anything)
    ended = [w for w in ("ci", "models", *present()) if "cancel-in-progress: ${{ github.ref != 'refs/heads/main' }}\n" not in text[w]]
    for w in ended:
        print(f"::error::{w}.yml: a push to main ends the run of the one before it")
    for j in every:
        print(f"::error::ci.yml: `{j}` runs every target on a push to main: `scripts/ci-paths.py since <the last green head>`, and all only where that is unknown")
    for _ in cached:
        print("::error::ci.yml: a coverage report goes through the cache, where other pushes' entries evict it: use upload-artifact and download-artifact (retention-days: 1)")
    if left or idle or slow or slow_apps or drafts or ended or every or cached:
        sys.exit(1)
    print(f"scripts/ci-paths.py: ok ({len(files)} files)")


if __name__ == "__main__":
    main()
