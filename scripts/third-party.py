#!/usr/bin/env python3
"""The third-party licence notices a release ships (scripts/release.sh third-party).

  scripts/third-party.py <about.json>   THIRD-PARTY.txt, on stdout, from cargo-about's JSON
  scripts/third-party.py test           its own check (scripts/release.sh test runs it)

cargo-about says which crates are linked and under which licences; the texts are the files each
crate ships: its licences, its NOTICE (Apache-2.0 §4(d)) and those of code it vendors. A crate
that ships none gets the licence's standard text, and one with neither fails the build.
"""
import json
import pathlib
import sys
import tempfile


def shipped_files(root):
    """The licence and notice files of a crate's source: any at its root, and in the directories
    below it (vendored code) its licences and notices."""
    for f in sorted(root.rglob("*")):
        top = ("LICENSE", "LICENCE", "NOTICE", "COPYING", "UNLICENSE", "COPYRIGHT")
        names = top if f.parent == root else ("LICENSE", "LICENCE", "NOTICE")
        if f.is_file() and f.name.upper().startswith(names) and f.suffix != ".rs":
            yield f


def render(about):
    used = []  # (crate "name version", its licence expression)
    texts = {}  # a text, to the "crate: file" that ship it
    for c in about["crates"]:
        p = c["package"]
        if not p["source"]:
            continue  # this workspace's own: LICENSE and NOTICE
        who = f"{p['name']} {p['version']}"
        used.append((who, c["license"]))
        root = pathlib.Path(p["manifest_path"]).parent
        found = [(f.relative_to(root).as_posix(), f.read_text(encoding="utf-8", errors="replace"))
                 for f in shipped_files(root)]
        # (a NOTICE alone is no licence text)
        if all(pathlib.PurePath(name).name.upper().startswith("NOTICE") for name, _ in found):
            standard = [(f"the standard {l['id']} text", l["text"]) for l in about["licenses"]
                        if any(u["crate"]["name"] == p["name"] and u["crate"]["version"] == p["version"]
                               for u in l["used_by"])]
            if not standard:
                sys.exit(f"third-party.py: no licence text for {who}")
            found += standard
        for name, text in found:
            text = "\n".join(line.rstrip() for line in text.strip().splitlines())
            texts.setdefault(text, []).append(f"{who}: {name}")
    out = ["Third-party software in leader0's node binaries, and its licences.", "",
           "The binaries also hold the Rust standard library (MIT OR Apache-2.0).", ""]
    out += [f"{who} ({license})" for who, license in sorted(used)]
    for text, by in sorted(texts.items(), key=lambda t: t[1]):
        out += ["", "=" * 80, *by, "-" * 80, text]
    return "\n".join(out) + "\n"


def test():
    with tempfile.TemporaryDirectory() as tmp:
        def crate(name, files, source="registry+x"):
            d = pathlib.Path(tmp, name)
            for f, text in files.items():
                (d / f).parent.mkdir(parents=True, exist_ok=True)
                (d / f).write_text(text)
            d.mkdir(exist_ok=True)
            return {
                "license": "MIT",
                "package": {"name": name, "version": "1.0.0", "source": source,
                            "manifest_path": str(d / "Cargo.toml")},
            }

        crates = [
            crate("ours", {"LICENSE": "our own text"}, source=None),
            crate("noticed", {"LICENSE-MIT": "shared text", "NOTICE.txt": "a notice",
                              "src/lib.rs": "code", "vendor/LICENSE": "vendored text",
                              "vendor/COPYING": "nested copying"}),
            crate("twin", {"LICENSE": "shared text\n"}),
            crate("bare", {}),
        ]
        about = {"crates": crates, "licenses": [
            {"id": "MIT", "text": "standard MIT", "used_by": [{"crate": crates[3]["package"]}]}]}
        out = render(about)
        for want in ("noticed 1.0.0", "twin 1.0.0", "bare 1.0.0", "a notice", "vendored text", "standard MIT"):
            assert want in out, f"{want!r} is missing"
        assert out.count("shared text") == 1, "one text two crates ship is printed once"
        for never in ("our own text", "ours 1.0.0", "nested copying", "code"):
            assert never not in out, f"{never!r} is in the notices"
        about["licenses"] = []
        try:
            render(about)
        except SystemExit as e:
            assert "bare" in str(e), e
        else:
            raise AssertionError("a crate with no licence text was accepted")
    print("third-party.py: self-test passed")


if __name__ == "__main__":
    if sys.argv[1:] == ["test"]:
        test()
    elif len(sys.argv) == 2:
        with open(sys.argv[1], encoding="utf-8") as f:
            sys.stdout.write(render(json.load(f)))
    else:
        sys.exit(__doc__)
