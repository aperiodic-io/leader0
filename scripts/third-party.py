#!/usr/bin/env python3
"""The third-party licence notices a release ships (scripts/release.sh third-party).

  scripts/third-party.py        THIRD-PARTY.txt, on stdout
  scripts/third-party.py test   its own check (scripts/release.sh test runs it)

The crates are those of the shipped binaries' packages in `cargo tree` run from the workspace's
root, as release.yml builds them: features unified over `default-members`, which links crates a
package resolved alone (`-p`) does not. The texts are the files each crate ships: its licences,
its NOTICE (Apache-2.0 §4(d)) and those of code it vendors. A crate with no licence file at its
root is shipped under Apache-2.0 if it offers it, else fails the release; `cargo deny check
licenses` (ci.yml) holds which licences are allowed.
"""
import json
import pathlib
import re
import subprocess
import sys
import tempfile

# the binaries a release ships (scripts/release.sh binaries), and the architectures
SHIPPED = {"leader0-node", "leader0-node-single"}
TARGETS = ("x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu")
LICENCE = ("LICENSE", "LICENCE", "COPYING", "UNLICENSE")


def linked(tree, roots):
    """(name, version) of every crate under the `roots` in `cargo tree --prefix depth`."""
    found, seen, taking = set(), set(), False
    for line in tree.splitlines():
        if not line:
            continue
        depth, name, version = line.split()[:3]
        if depth == "0":
            taking = name in roots
            seen.add(name)
        if taking:
            found.add((name, version.removeprefix("v")))
    if not roots or roots - seen:
        sys.exit(f"third-party.py: cargo tree holds no package {sorted(roots - seen) or SHIPPED}")
    return found


def shipped_files(root):
    """The licence and notice files of a crate's source: any at its root, and in the directories
    below it (vendored code) its licences and notices."""
    for f in sorted(root.rglob("*")):
        top = (*LICENCE, "NOTICE", "COPYRIGHT")
        names = top if f.parent == root else ("LICENSE", "LICENCE", "NOTICE")
        if f.is_file() and f.name.upper().startswith(names) and f.suffix != ".rs":
            yield f


def render(packages):
    """THIRD-PARTY.txt of `packages`, as `cargo metadata` describes them."""
    used = []  # (crate "name version", its licence expression)
    texts = {}  # a text, to the "crate: file" that ship it
    for p in packages:
        if not p["source"]:
            continue  # this workspace's own: LICENSE and NOTICE
        who = f"{p['name']} {p['version']}"
        used.append((who, p["license"]))
        root = pathlib.Path(p["manifest_path"]).parent
        files = list(shipped_files(root))
        found = [(f.relative_to(root).as_posix(), f.read_text(encoding="utf-8", errors="replace"))
                 for f in files]
        if not any(f.parent == root and f.name.upper().startswith(LICENCE) for f in files):
            # (some crates publish none: one that offers Apache-2.0 is shipped under it, and its
            # text is this repository's own LICENSE; any other has to be dealt with by hand)
            if "Apache-2.0" not in re.split(r" OR |/", p["license"] or ""):
                sys.exit(f"third-party.py: {who} ({p['license']}) ships no licence file")
            apache = pathlib.Path(__file__).resolve().parent.parent / "LICENSE"
            found.append(("Apache-2.0 (the crate ships no licence file)", apache.read_text(encoding="utf-8")))
        for name, text in found:
            text = "\n".join(line.rstrip() for line in text.strip().splitlines())
            texts.setdefault(text, []).append(f"{who}: {name}")
    out = ["Third-party software in leader0's node binaries, and its licences.", "",
           "The binaries also hold the Rust standard library (MIT OR Apache-2.0).", ""]
    out += [f"{who} ({license})" for who, license in sorted(used)]
    for text, by in sorted(texts.items(), key=lambda t: t[1]):
        out += ["", "=" * 80, *by, "-" * 80, text]
    return "\n".join(out) + "\n"


def cargo(*args):
    return subprocess.check_output(["cargo", *args], text=True,
                                   cwd=pathlib.Path(__file__).resolve().parent.parent)


def notices():
    meta = json.loads(cargo("metadata", "--locked", "--format-version", "1"))
    ours = set(meta["workspace_default_members"])
    roots = {p["name"] for p in meta["packages"] if p["id"] in ours
             and any("bin" in t["kind"] and t["name"] in SHIPPED for t in p["targets"])}
    crates = set()
    for target in TARGETS:
        tree = cargo("tree", "--locked", "-e", "normal", "--target", target,
                     "--prefix", "depth", "--no-dedupe", "-f", " {p}")
        crates |= linked(tree, roots)
    return render([p for p in meta["packages"] if (p["name"], p["version"]) in crates])


def test():
    tree = """0 bench v1.0.0 (/w/bench)
1 only-bench v1.0.0

0 node v1.0.0 (/w/node)
1 dep v2.0.0
2 unified v3.0.0 (proc-macro)

0 tool v1.0.0 (/w/tool)
1 only-tool v1.0.0
"""
    got = linked(tree, {"node"})
    assert got == {("node", "1.0.0"), ("dep", "2.0.0"), ("unified", "3.0.0")}, got
    try:
        linked(tree, {"node", "gone"})
    except SystemExit as e:
        assert "gone" in str(e), e
    else:
        raise AssertionError("a shipped package the tree does not hold was accepted")

    with tempfile.TemporaryDirectory() as tmp:
        def crate(name, files, source="registry+x", license="MIT"):
            d = pathlib.Path(tmp, name)
            d.mkdir(exist_ok=True)
            for f, text in files.items():
                (d / f).parent.mkdir(parents=True, exist_ok=True)
                (d / f).write_text(text)
            return {"name": name, "version": "1.0.0", "source": source, "license": license,
                    "manifest_path": str(d / "Cargo.toml")}

        out = render([
            crate("ours", {"LICENSE": "our own text"}, source=None),
            crate("noticed", {"LICENSE-MIT": "shared text", "NOTICE.txt": "a notice",
                              "src/lib.rs": "code", "vendor/LICENSE": "vendored text",
                              "vendor/COPYING": "nested copying"}),
            crate("twin", {"LICENSE": "shared text\n"}),
        ])
        for want in ("noticed 1.0.0", "twin 1.0.0", "a notice", "vendored text"):
            assert want in out, f"{want!r} is missing"
        assert out.count("shared text") == 1, "one text two crates ship is printed once"
        for never in ("our own text", "ours 1.0.0", "nested copying", "code"):
            assert never not in out, f"{never!r} is in the notices"
        out = render([crate("dual", {}, license="MIT OR Apache-2.0"), crate("slashed", {}, license="MIT/Apache-2.0")])
        for want in ("dual 1.0.0: Apache-2.0", "slashed 1.0.0: Apache-2.0", "TERMS AND CONDITIONS"):
            assert want in out, f"{want!r} is missing"
        try:
            render([crate("both", {}, license="Apache-2.0 AND MIT")])
        except SystemExit as e:
            assert "both" in str(e), e
        else:
            raise AssertionError("a file-less crate that needs more than Apache-2.0 was accepted")
        for name, files in (("bare", {}), ("noticeonly", {"NOTICE": "n"}),
                            ("copyrightonly", {"COPYRIGHT": "c"}), ("vendoronly", {"v/LICENSE": "v"})):
            try:
                render([crate(name, files)])
            except SystemExit as e:
                assert name in str(e), e
            else:
                raise AssertionError(f"{name}, with no licence file at its root, was accepted")
    print("third-party.py: self-test passed")


if __name__ == "__main__":
    if sys.argv[1:] == ["test"]:
        test()
    elif not sys.argv[1:]:
        sys.stdout.write(notices())
    else:
        sys.exit(__doc__)
