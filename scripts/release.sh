#!/usr/bin/env bash
# What release.yml runs (docs/RELEASING.md), each step runnable by hand:
#
#   scripts/release.sh versions <version>          every manifest says <version>, or fail naming it
#   scripts/release.sh binaries <version> <target> <out>
#                                                  leader0-<version>-<target>.tar.gz of target/<target>/release
#   scripts/release.sh c-tarballs <version> <out>  leader0-client-{c,cpp}-<version>.tar.gz
#   scripts/release.sh c-check <version> <out>     each C/C++ tarball configured, built and installed
#                                                  alone, and an example built against the install
#   scripts/release.sh notes <version>             the release's notes: docs/releases/<version>.md
#   scripts/release.sh sums <dir>                  SHA256SUMS of the tarballs in <dir>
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
  local want=$1 bad=0
  [[ $want =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || die "not a version: $want"
  while IFS= read -r l; do
    if [ "${l##*: }" = "$want" ]; then echo "ok   $l"; else echo "BAD  $l (want $want)"; bad=1; fi
  done < <(manifests)
  grep -q "^## \[$want\]" "$root/CHANGELOG.md" || { echo "BAD  CHANGELOG.md has no '## [$want]' section"; bad=1; }
  [ -f "$root/docs/releases/$want.md" ] || { echo "BAD  no docs/releases/$want.md (the release's notes)"; bad=1; }
  [ $bad = 0 ] || die "versions differ from $want"
}

binaries() {
  local v=$1 target=$2 out=$3 name="leader0-$1-$2"
  local dir; dir=$(mktemp -d)
  mkdir -p "$dir/$name" "$out"
  for b in leader0-node leader0-node-community; do
    install -m 755 "$root/target/$target/release/$b" "$dir/$name/$b"
  done
  cp "$root/LICENSE" "$root/NOTICE" "$dir/$name/"
  cat > "$dir/$name/README.md" <<EOF
# Leader0 $v ($target)

- \`leader0-node\`: Core, the clustered node and its admin CLI
- \`leader0-node-community\`: Community, one node and its admin CLI

Linux only, linked against glibc. Getting started: https://github.com/aperiodic-io/leader0#try-it-about-ten-minutes
EOF
  tar -C "$dir" --owner=0 --group=0 --numeric-owner --sort=name -czf "$out/$name.tar.gz" "$name"
  rm -rf "$dir"
  echo "$out/$name.tar.gz"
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

sums() { (cd "$1" && sha256sum -- *.tar.gz > SHA256SUMS && cat SHA256SUMS); }

cmd=${1:-}; shift || true
case $cmd in
  versions) versions "$@" ;;
  binaries) binaries "$@" ;;
  c-tarballs) c_tarballs "$@" ;;
  c-check) c_check "$@" ;;
  notes) notes "$@" ;;
  sums) sums "$@" ;;
  *) sed -n '2,13p' "$0" >&2; exit 64 ;;
esac
