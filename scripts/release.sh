#!/usr/bin/env bash
# What release.yml runs (docs/RELEASING.md), each step runnable by hand:
#
#   scripts/release.sh versions <version>          every manifest says <version>, or fail naming it
#   scripts/release.sh third-party <file>          the licences of the crates in the shipped binaries
#   scripts/release.sh binaries <version> <target> <out>
#                                                  leader0-<version>-<target>.tar.gz of target/<target>/release,
#                                                  with target/THIRD-PARTY.txt (third-party)
#   scripts/release.sh c-tarballs <version> <out>  leader0-client-{c,cpp}-<version>.tar.gz
#   scripts/release.sh c-check <version> <out>     each C/C++ tarball configured, built and installed
#                                                  alone, and an example built against the install
#   scripts/release.sh python-dists <version> <out>  the Python SDK's sdist, its pure wheel and its
#                                                  Linux wheel with the trace codec (build, twine and
#                                                  auditwheel on the PATH)
#   scripts/release.sh notes <version>             the release's notes: docs/releases/<version>.md
#   scripts/release.sh sums <dir>                  SHA256SUMS of the tarballs in <dir>
#   scripts/release.sh next <version> <patch|minor|major|none>   the version after <version>
#   scripts/release.sh set-version <version> [date]  every version source, the CHANGELOG and the
#                                                  README version references set to <version> (cut-release.yml)
#   scripts/release.sh crates-to-publish <version> <crate>...   those crates.io has no <version> of
#   scripts/release.sh test                        its own check
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
die() { echo "release.sh: $*" >&2; exit 1; }

# Each manifest's version, one line each: `<file>: <version>`.
manifests() {
  python3 - "$root" <<'EOF'
import json, re, sys, tomllib, pathlib
root = pathlib.Path(sys.argv[1])
def toml(p): return tomllib.loads((root / p).read_text())
def line(p, v): print(f"{p}: {v}")
line("Cargo.toml", toml("Cargo.toml")["workspace"]["package"]["version"])
rust = toml("clients/rust/Cargo.toml")
line("clients/rust/Cargo.toml", rust["package"]["version"])
line("clients/rust/Cargo.toml [dependencies.leader0-wire]", rust["dependencies"]["leader0-wire"]["version"])
lock = toml("Cargo.lock")
for pkg in lock["package"]:
    if pkg["name"] in ("leader0-wire", "leader0-client") and "source" not in pkg:
        line(f"Cargo.lock {pkg['name']}", pkg["version"])
# (the adapters' workspace, once it is there)
if (root / "apps/Cargo.toml").exists():
    line("apps/Cargo.toml", toml("apps/Cargo.toml")["workspace"]["package"]["version"])
    for pkg in toml("apps/Cargo.lock")["package"]:
        if pkg["name"].startswith("leader0-") and "source" not in pkg:
            line(f"apps/Cargo.lock {pkg['name']}", pkg["version"])
line("clients/typescript/package.json", json.loads((root / "clients/typescript/package.json").read_text())["version"])
plock = json.loads((root / "clients/typescript/package-lock.json").read_text())
line("clients/typescript/package-lock.json", plock["version"])
line("clients/typescript/package-lock.json packages['']", plock["packages"][""]["version"])
py = root / "clients/python/pyproject.toml"
if py.exists():
    line("clients/python/pyproject.toml", toml("clients/python/pyproject.toml")["project"]["version"])
    init = (root / "clients/python/src/leader0_client/__init__.py").read_text()
    m = re.search(r'^__version__ = "([^"]+)"', init, re.M)
    if m:
        line("clients/python/src/leader0_client/__init__.py", m.group(1))
for p in ("clients/c/CMakeLists.txt", "clients/cpp/CMakeLists.txt"):
    line(p, re.search(r"project\(\S+ VERSION (\S+)", (root / p).read_text()).group(1))
line("clients/c/include/leader0.h", re.search(r'#define LEADER0_VERSION "([^"]+)"', (root / "clients/c/include/leader0.h").read_text()).group(1))
line("clients/rust/src/testkit.rs IMAGE", re.search(r'pub const IMAGE: &str = "ghcr.io/aperiodic-io/leader0:([^"]+)"', (root / "clients/rust/src/testkit.rs").read_text()).group(1))
EOF
}

versions() {
  local want=$1 bad=0 lines
  [[ $want =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || die "not a version: $want"
  # (first whole: a manifest that cannot be read stops the list, and must fail the check)
  lines=$(manifests) || die "a version source cannot be read"
  while IFS= read -r l; do
    if [ "${l##*: }" = "$want" ]; then echo "ok   $l"; else echo "BAD  $l (want $want)"; bad=1; fi
  done <<< "$lines"
  grep -q "^## \[$want\]" "$root/CHANGELOG.md" || { echo "BAD  CHANGELOG.md has no '## [$want]' section"; bad=1; }
  [ -f "$root/docs/releases/$want.md" ] || { echo "BAD  no docs/releases/$want.md (the release's notes)"; bad=1; }
  [ $bad = 0 ] || die "versions differ from $want"
}

binaries() {
  local v=$1 target=$2 out=$3 name="leader0-$1-$2"
  local dir; dir=$(mktemp -d)
  mkdir -p "$dir/$name" "$out"
  for b in leader0-node leader0-node-single; do
    install -m 755 "$root/target/$target/release/$b" "$dir/$name/$b"
  done
  cp "$root/LICENSE" "$root/NOTICE" "$dir/$name/"
  cp "$root/target/THIRD-PARTY.txt" "$dir/$name/" \
    || die "no target/THIRD-PARTY.txt: scripts/release.sh third-party target/THIRD-PARTY.txt"
  cat > "$dir/$name/README.md" <<EOF
# Leader0 $v ($target)

- \`leader0-node\`: Core, a node of a cell of one or three, and its admin CLI
- \`leader0-node-single\`: one node and its admin CLI

Linux only, linked against glibc. Getting started: https://github.com/aperiodic-io/leader0#quickstart-a-three-node-docker-cluster
EOF
  tar -C "$dir" --owner=0 --group=0 --numeric-owner --sort=name -czf "$out/$name.tar.gz" "$name"
  rm -rf "$dir"
  echo "$out/$name.tar.gz"
}

# THIRD-PARTY.txt: every crate linked into the shipped binaries, with its licence and notice files.
third_party() {
  local out=$1
  mkdir -p "$(dirname "$out")"
  "$root/scripts/third-party.py" > "$out"
  echo "$out"
}

# A client's directory as a tarball holds it: headers, sources, the build file, its pkg-config
# template, examples, the licence; not its tests, fuzz targets or CI script.
copy_client() {
  local from=$1 to=$2
  mkdir -p "$to"
  (cd "$from" && cp -R CMakeLists.txt ./*.pc.in include src examples LICENSE NOTICE README.md "$to/")
}

c_tarballs() {
  local v=$1 out=$2 dir; dir=$(mktemp -d)
  local c="leader0-client-c-$v" cpp="leader0-client-cpp-$v"
  mkdir -p "$out"
  copy_client "$root/clients/c" "$dir/$c"
  # (libleader0-client++ builds libleader0-client beside it, from ../c: the tarball holds both)
  copy_client "$root/clients/cpp" "$dir/$cpp/cpp"
  copy_client "$root/clients/c" "$dir/$cpp/c"
  cp "$root/LICENSE" "$root/NOTICE" "$dir/$cpp/"
  cat > "$dir/$cpp/README.md" <<EOF
# leader0-client for C++ $v (libleader0-client++)

The C++ client (\`cpp/\`, [its README](cpp/README.md)) and the C client it is built on (\`c/\`).

    cmake -S cpp -B build -DCMAKE_BUILD_TYPE=Release && cmake --build build && cmake --install build
EOF
  for t in "$c" "$cpp"; do
    tar -C "$dir" --owner=0 --group=0 --numeric-owner --sort=name -czf "$out/$t.tar.gz" "$t"
    echo "$out/$t.tar.gz"
  done
  rm -rf "$dir"
}

# One install of a tarball's client: its pkg-config module `name` at version `v`, and its library
# `lib<name>.a` (or `.so`) beside it; prints the directory of its .pc file.
c_installed() {
  local prefix=$1 name=$2 v=$3 pc
  pc=$(find "$prefix" -name "$name.pc" -printf '%h')
  [ -n "$pc" ] || die "no $name.pc installed"
  [ "$(PKG_CONFIG_PATH=$pc pkg-config --modversion "$name")" = "$v" ] || die "$name.pc is not $v"
  [ -e "$(dirname "$pc")/lib$name.a" ] || [ -e "$(dirname "$pc")/lib$name.so" ] || die "no lib$name.a or .so installed"
  echo "$pc"
}

c_check() {
  local v=$1 out=$2 dir; dir=$(mktemp -d)
  local c="leader0-client-c-$v" cpp="leader0-client-cpp-$v" pc
  tar -C "$dir" -xzf "$out/$c.tar.gz"
  tar -C "$dir" -xzf "$out/$cpp.tar.gz"
  cmake -S "$dir/$c" -B "$dir/c-build" -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX="$dir/c-prefix" > /dev/null
  cmake --build "$dir/c-build" -j > /dev/null
  cmake --install "$dir/c-build" > /dev/null
  pc=$(c_installed "$dir/c-prefix" leader0-client "$v")
  # shellcheck disable=SC2046
  cc -o "$dir/produce" "$dir/$c/examples/produce.c" $(PKG_CONFIG_PATH=$pc pkg-config --cflags --libs --static leader0-client)
  cmake -S "$dir/$cpp/cpp" -B "$dir/cpp-build" -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX="$dir/cpp-prefix" > /dev/null
  cmake --build "$dir/cpp-build" -j > /dev/null
  cmake --install "$dir/cpp-build" > /dev/null
  pc=$(c_installed "$dir/cpp-prefix" 'leader0-client++' "$v")
  # shellcheck disable=SC2046
  c++ -std=c++17 -o "$dir/tail" "$dir/$cpp/cpp/examples/tail.cpp" $(PKG_CONFIG_PATH=$pc pkg-config --cflags --libs --static 'leader0-client++')
  echo "the C and C++ tarballs build, install and link an example ($v)"
  rm -rf "$dir"
}

notes() {
  local f="$root/docs/releases/$1.md"
  [ -f "$f" ] || die "no $f"
  cat "$f"
}

# The Python SDK's files for PyPI. The codec is a library of this machine's platform, so the wheel
# that carries it is a platform's (auditwheel refuses one that needs a newer glibc than its tag
# says), and the pure one, which every other platform installs, is built before the library is there.
python_dists() {
  local v=$1 out=$2 py=$root/clients/python w
  w=$(mktemp -d)
  rm -rf "$py"/build "$py"/src/leader0_client/libleader0_codec.*
  python -m build --outdir "$out" "$py"
  "$root/clients/codec/build.sh"
  python -m build --wheel --outdir "$w" "$py"
  python -m wheel tags --remove --platform-tag linux_x86_64 "$w"/*.whl
  auditwheel repair --plat manylinux_2_34_x86_64 --wheel-dir "$out" "$w"/*.whl
  rm -rf "$w"
  twine check --strict "$out"/*
  ls "$out"
  python3 - "$v" "$out" <<'EOF'
import glob, sys, zipfile
v, out = sys.argv[1:]
def one(pattern):
    found = glob.glob(f"{out}/leader0_client-{v}{pattern}")
    assert len(found) == 1, f"{pattern}: {found}"
    return found[0]
def codec(wheel): return any("libleader0_codec.so" in n for n in zipfile.ZipFile(wheel).namelist())
one(".tar.gz")
assert not codec(one("-py3-none-any.whl")), "the pure wheel carries one platform's codec"
linux = one("-py3-none-manylinux_2_34_x86_64.whl")
assert codec(linux), "the platform wheel has no codec"
names = zipfile.ZipFile(linux).namelist()
assert "leader0_client/libleader0_codec.NOTICES" in names, "the codec without its libraries' licenses"
EOF
}

sums() { (cd "$1" && sha256sum -- *.tar.gz > SHA256SUMS && cat SHA256SUMS); }


# The version after <version>: patch, minor or major as semver counts, or none (itself).
next() {
  local v=$1 bump=$2
  [[ $v =~ ^([0-9]+)\.([0-9]+)\.([0-9]+)$ ]] || die "not a version: $v"
  local x=${BASH_REMATCH[1]} y=${BASH_REMATCH[2]} z=${BASH_REMATCH[3]}
  case $bump in
    none) echo "$x.$y.$z" ;;
    patch) echo "$x.$y.$((z + 1))" ;;
    minor) echo "$x.$((y + 1)).0" ;;
    major) echo "$((x + 1)).0.0" ;;
    *) die "not a bump (patch, minor, major or none): $bump" ;;
  esac
}

# Every version source (`manifests`), the lockfiles' workspace crates, the CHANGELOG (the pull
# requests' entries, changelog.d/*.md, gathered into its Unreleased section and removed, and that
# section becomes <version>'s, under a new empty Unreleased), the README's version
# references and the Go README's install line, from the workspace's version to <version>; the
# release's notes, docs/releases/<version>.md, begun where there are none. Text edits only: no
# cargo, no npm.
set_version() {
  local new=$1 date=${2:-$(date -u +%F)}
  [[ $new =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || die "not a version: $new"
  python3 - "$root" "$new" "$date" <<'EOF'
import json, pathlib, re, sys, tomllib
root, new, date = pathlib.Path(sys.argv[1]), sys.argv[2], sys.argv[3]
old = tomllib.loads((root / "Cargo.toml").read_text())["workspace"]["package"]["version"]
if new == old:
    sys.exit(f"release.sh: the workspace is at {new} already")
# (read and checked before anything is written)
fragments = sorted((root / "changelog.d").glob("*.md"))
entries = [f.read_text().strip() for f in fragments]
for f, e in zip(fragments, entries):
    if not e.startswith("- "):
        sys.exit(f"release.sh: changelog.d/{f.name}: not a list of entries (it starts with no '- ')")
def edit(path, fn):
    f = root / path
    if not f.exists():
        return
    a = f.read_text()
    b = fn(a)
    if b == a:
        sys.exit(f"release.sh: {path}: nothing at {old} to set to {new}")
    f.write_text(b)
def once(pattern, repl, flags=0):
    def fn(t):
        out, n = re.subn(pattern, repl, t, count=1, flags=flags)
        return out if n else t
    return fn
q = re.escape(old)
# the workspace's version, in its [workspace.package]
edit("Cargo.toml", once(r'(\[workspace\.package\][^\[]*?\nversion = ")' + q + '"', r'\g<1>' + new + '"'))
edit("clients/rust/Cargo.toml", lambda t: once(r'(leader0-wire = \{[^}]*version = ")' + q + '"', r'\g<1>' + new + '"')(
    once(r'^version = "' + q + '"', 'version = "' + new + '"', re.M)(t)))
# a lockfile's workspace crates: [[package]] leader0-* with no source
def lock(t):
    blocks = t.split("\n[[package]]\n")
    for i, b in enumerate(blocks):
        if re.search(r'^name = "leader0-[\w-]+"$', b, re.M) and not re.search(r'^source = ', b, re.M):
            blocks[i] = re.sub(r'^version = "' + q + '"$', 'version = "' + new + '"', b, count=1, flags=re.M)
    return "\n[[package]]\n".join(blocks)
edit("apps/Cargo.toml", once(r'(\[workspace\.package\][^\[]*?\nversion = ")' + q + '"', r'\g<1>' + new + '"'))
for l in ("Cargo.lock", "apps/Cargo.lock", "fuzz/Cargo.lock", "jepsen/sidecar/Cargo.lock"):
    edit(l, lock)
edit("clients/typescript/package.json", once(r'"version": "' + q + '"', '"version": "' + new + '"'))
# (the lockfile's own version and its root package's: its first two)
edit("clients/typescript/package-lock.json", lambda t: re.sub(r'"version": "' + q + '"', '"version": "' + new + '"', t, count=2))
edit("clients/python/pyproject.toml", once(r'^version = "' + q + '"', 'version = "' + new + '"', re.M))
edit("clients/python/src/leader0_client/__init__.py", once(r'^__version__ = "' + q + '"', '__version__ = "' + new + '"', re.M))
for c in ("clients/c/CMakeLists.txt", "clients/cpp/CMakeLists.txt"):
    edit(c, once(r'(project\(\S+ VERSION )' + q, r'\g<1>' + new))
edit("clients/c/include/leader0.h", once(r'#define LEADER0_VERSION "' + q + '"', '#define LEADER0_VERSION "' + new + '"'))
edit("clients/rust/src/testkit.rs", once(r'(ghcr\.io/aperiodic-io/leader0:)' + q + '"', r'\g<1>' + new + '"'))
edit("clients/go/README.md", lambda t: t.replace("clients/go@v" + old, "clients/go@v" + new))
# every version reference in the README: the install table and the quickstart's image tags
def readme(t):
    return t.replace(old, new)
edit("README.md", readme)
def changelog(t):
    heading = f"## [{new}] - {date}"
    gathered = "".join(e + "\n\n" for e in entries)
    if re.search(r'^## \[Unreleased\]$', t, re.M):
        # (a function: an entry's backslashes are text, not a replacement's)
        t = re.sub(r'^## \[Unreleased\]\n\n?', lambda _: f"## [Unreleased]\n\n{heading}\n\n{gathered}", t, count=1, flags=re.M)
    else:
        first = gathered or f"- Version {new}.\n\n"
        t = re.sub(r'^(?=## \[)', lambda _: f"{heading}\n\n{first}", t, count=1, flags=re.M)
    link = f"[{new}]: https://github.com/aperiodic-io/leader0/releases/tag/v{new}"
    m = re.search(r'^\[\d+\.\d+\.\d+\]: ', t, re.M)
    return t[:m.start()] + link + "\n" + t[m.start():] if m else t.rstrip("\n") + "\n\n" + link + "\n"
edit("CHANGELOG.md", changelog)
for f in fragments:
    f.unlink()
notes = root / "docs/releases" / f"{new}.md"
if not notes.exists():
    notes.parent.mkdir(parents=True, exist_ok=True)
    notes.write_text(
        f"Leader0 {new}: the node's images and binaries, and every SDK, at {new}.\n\n"
        f"What changed: [CHANGELOG.md](https://github.com/aperiodic-io/leader0/blob/v{new}/CHANGELOG.md).\n"
        f"How to install: [README.md](https://github.com/aperiodic-io/leader0/blob/v{new}/README.md#install).\n")
print(f"{old} -> {new}")
EOF
}

# Of the crates named, those crates.io has no <version> of (a release re-run after its crates
# published publishes none again: crates.io refuses a version twice).
crates_to_publish() {
  local v=$1; shift
  local c code
  for c in "$@"; do
    code=$(curl -sS -o /dev/null -w '%{http_code}' -A "leader0-release (github.com/aperiodic-io/leader0)" \
      "https://crates.io/api/v1/crates/$c/$v")
    case $code in
      200) echo "crates.io has $c $v already: not published again" >&2 ;;
      404) echo "$c" ;;
      *) die "crates.io answered $code for $c $v" ;;
    esac
  done
}

# The files a version lives in (`manifests`, `set_version`), as a scratch copy holds them.
VERSIONED="Cargo.toml Cargo.lock fuzz/Cargo.lock jepsen/sidecar/Cargo.lock clients/rust/Cargo.toml
  clients/rust/src/testkit.rs clients/typescript/package.json clients/typescript/package-lock.json
  clients/python/pyproject.toml clients/python/src/leader0_client/__init__.py clients/c/CMakeLists.txt
  clients/c/include/leader0.h clients/cpp/CMakeLists.txt CHANGELOG.md README.md clients/go/README.md"

# A job that can publish (a registry's secret, or a token that may write anything, which is every
# step's of its job) runs no build, which would run its dependencies' code. The builds are a list
# of commands: a tripwire, not a proof.
publishers_build_nothing() {
  python3 - "$root/.github/workflows/release.yml" <<'EOF'
import re, sys
text = re.sub(r"(?m)(^|\s)#.*$", "", open(sys.argv[1]).read()).replace("\\\n", " ")
head, body = text.split("\njobs:\n")
credential = (r": *['\"]?write\b(?!\))|secrets: *inherit|\(\s*secrets\s*\)|secrets\s*\[|secrets\.\*"
              r"|secrets\.(?!GITHUB_TOKEN\b)\w+(?! != '')\b")
assert re.search(r"(?m)^permissions: \{ contents: read \}$", head) and not re.search(credential, head), "the workflow's own permissions or env"
jobs = dict(re.findall(r"^  ([\w-]+):[^\n]*\n(.*?)(?=^  [\w-]+:|\Z)", body, re.M | re.S))
can = {n for n, b in jobs.items() if re.search(credential, b)}
assert can == {"draft", "images", "crates-publish", "npm-publish", "pypi-publish", "release"}, f"jobs that can publish: {can}"
builds = (r"\bnpm\b.* (ci|i|install|pack|run|test)\b|\bnpx\b|-m +build\b|\buv +build|python-dists|c-check|\bcmake\b|\bgo +(build|install|run|test|vet)\b|\b(build|ci)\.sh"
          r"|\bpip3? +install +(?!-q --only-binary :all: twine$)|\bcargo +(\+\S+ +)?(b|build|check|rustc|r|run|t|test|nextest|install|package)\b"
          r"|\bcargo +publish(?!.*--no-verify)|\bnpm +publish(?!.*--ignore-scripts)")
for n in sorted(can):
    m = re.search(builds, jobs[n], re.M)
    assert not m, f"{n} builds beside its credential: {m[0]}"
EOF
}

# Its own check (CI's release dry run runs it): `next` counts as semver does, and `set-version`
# on a copy of this tree moves every version source, and only those, so that `versions` then
# passes for the new version and fails for the old.
self_test() {
  publishers_build_nothing
  # (a fragment set-version would refuse is found on its pull request, not at the release)
  # (and one it would not gather at all: another name, or in a directory below)
  local f
  for f in "$root"/changelog.d/*; do
    [ -e "$f" ] || continue
    [[ -f $f && $f == *.md ]] || die "changelog.d/${f##*/}: not a .md file, so set-version would not gather it"
    [[ $(< "$f") == "- "* ]] || die "changelog.d/${f##*/}: not a list of entries (it starts with no '- ')"
  done
  local t; t=$(mktemp -d)
  trap 'rm -rf "$t"' RETURN
  expect() { [ "$2" = "$3" ] || die "self-test: $1: got '$2', want '$3'"; }
  expect "next 0.9.0 patch" "$(next 0.9.0 patch)" 0.9.1
  expect "next 0.9.3 minor" "$(next 0.9.3 minor)" 0.10.0
  expect "next 0.9.3 major" "$(next 0.9.3 major)" 1.0.0
  expect "next 1.2.3 none" "$(next 1.2.3 none)" 1.2.3
  ! (next 1.2 patch) 2> /dev/null || die "self-test: next took a version that is not X.Y.Z"
  ! (next 1.2.3 huge) 2> /dev/null || die "self-test: next took a bump that is not patch, minor, major or none"
  local old; old=$(python3 -c 'import tomllib,sys; print(tomllib.load(open(sys.argv[1],"rb"))["workspace"]["package"]["version"])' "$root/Cargo.toml")
  local new; new=$(next "$old" patch)
  mkdir -p "$t/scripts" "$t/docs/releases"
  cp "$root/scripts/release.sh" "$t/scripts/"
  cp "$root/docs/releases/$old.md" "$t/docs/releases/"
  for f in $VERSIONED; do mkdir -p "$t/$(dirname "$f")"; cp "$root/$f" "$t/$f"; done
  # the adapters' workspace (docs/proposals/one-node-binary.md), stood in for until it is there:
  # its version and its lockfile's are version sources too
  mkdir -p "$t/apps"
  printf '[workspace.package]\nversion = "%s"\n' "$old" > "$t/apps/Cargo.toml"
  printf 'version = 4\n\n[[package]]\nname = "leader0-gateway"\nversion = "0.0.1"\n' > "$t/apps/Cargo.lock"
  ! "$t/scripts/release.sh" versions "$old" > /dev/null 2>&1 || die "self-test: a stale apps/Cargo.lock passed"
  # (a manifest that cannot be read fails the check, not only the sources listed after it)
  mv "$t/apps/Cargo.lock" "$t/apps/lock.away"
  ! "$t/scripts/release.sh" versions "$old" > /dev/null 2>&1 || die "self-test: no apps/Cargo.lock passed"
  mv "$t/apps/lock.away" "$t/apps/Cargo.lock"
  sed -i "s/0\.0\.1/$old/" "$t/apps/Cargo.lock"
  "$t/scripts/release.sh" versions "$old" > /dev/null || die "self-test: the copy is not at $old"
  # (the pull requests' entries, one file each, over the copy's Unreleased section as it is)
  mkdir -p "$t/changelog.d"
  printf -- '- entry b\n  of two lines.\n' > "$t/changelog.d/b.md"
  printf -- '- entry a, a \\1 and a \\n as written.\n' > "$t/changelog.d/a.md"
  echo 'no bullet' > "$t/changelog.d/c.md"
  ! "$t/scripts/release.sh" set-version "$new" 2026-01-02 > /dev/null 2>&1 \
    || die "self-test: set-version gathered a changelog fragment that is no list"
  "$t/scripts/release.sh" versions "$old" > /dev/null || die "self-test: a refused set-version changed the copy"
  rm "$t/changelog.d/c.md"
  "$t/scripts/release.sh" set-version "$new" 2026-01-02 > /dev/null
  expect "the release's first entries" "$(sed -n "/^## \[$new\]/,+5p" "$t/CHANGELOG.md" | tail -n +3)" $'- entry a, a \\1 and a \\n as written.\n\n- entry b\n  of two lines.'
  [ -z "$(ls -A "$t/changelog.d" 2> /dev/null)" ] || die "self-test: set-version left changelog fragments"
  "$t/scripts/release.sh" versions "$new" > /dev/null || die "self-test: after set-version, a source is not at $new"
  ! "$t/scripts/release.sh" versions "$old" > /dev/null 2>&1 || die "self-test: after set-version, versions still passes for $old"
  grep -q "^version = \"$new\"" "$t/apps/Cargo.lock" && grep -q "^version = \"$new\"" "$t/apps/Cargo.toml" \
    || die "self-test: set-version left the apps workspace at $old"
  grep -q "^## \[$new\] - 2026-01-02$" "$t/CHANGELOG.md" || die "self-test: no CHANGELOG heading for $new"
  grep -q "^## \[Unreleased\]$" "$t/CHANGELOG.md" || die "self-test: no new Unreleased section"
  grep -q "^\[$new\]: https://github.com/aperiodic-io/leader0/releases/tag/v$new$" "$t/CHANGELOG.md" || die "self-test: no link for $new"
  [ -f "$t/docs/releases/$new.md" ] || die "self-test: no docs/releases/$new.md"
  grep -q "clients/go@v$new" "$t/clients/go/README.md" || die "self-test: the Go README still installs another version"
  ! grep -q "$old" "$t/README.md" || die "self-test: README.md still names $old"
  grep -q "ghcr.io/aperiodic-io/leader0:$new" "$t/README.md" \
    || die "self-test: README.md does not use the node image at $new"
  for l in fuzz/Cargo.lock jepsen/sidecar/Cargo.lock; do
    ! grep -A1 -E '^name = "leader0-(client|wire|node|storage)"$' "$t/$l" | grep -q "^version = \"$old\"" \
      || die "self-test: $l still has a workspace crate at $old"
  done
  ! ("$t/scripts/release.sh" set-version "$new" > /dev/null 2>&1) || die "self-test: set-version to the version it is at went on"
  # a binaries tarball holds the licences of the crates built into them, or is not made
  mkdir -p "$t/target/fake/release"
  cp "$root/LICENSE" "$root/NOTICE" "$t/"
  for b in leader0-node leader0-node-single; do echo binary > "$t/target/fake/release/$b"; done
  ! "$t/scripts/release.sh" binaries "$new" fake "$t/dist" > /dev/null 2>&1 \
    || die "self-test: a binaries tarball was made with no target/THIRD-PARTY.txt"
  echo "the notices" > "$t/target/THIRD-PARTY.txt"
  "$t/scripts/release.sh" binaries "$new" fake "$t/dist" > /dev/null
  expect "the tarball's THIRD-PARTY.txt" "$(tar -xzOf "$t/dist/leader0-$new-fake.tar.gz" "leader0-$new-fake/THIRD-PARTY.txt")" "the notices"
  "$root/scripts/third-party.py" test
  echo "release.sh: self-test passed ($old -> $new)"
}

cmd=${1:-}; shift || true
case $cmd in
  versions) versions "$@" ;;
  third-party) third_party "$@" ;;
  binaries) binaries "$@" ;;
  c-tarballs) c_tarballs "$@" ;;
  c-check) c_check "$@" ;;
  python-dists) python_dists "$@" ;;
  notes) notes "$@" ;;
  sums) sums "$@" ;;
  next) next "$@" ;;
  crates-to-publish) crates_to_publish "$@" ;;
  set-version) set_version "$@" ;;
  test) self_test ;;
  *) sed -n '2,21p' "$0" >&2; exit 64 ;;
esac
