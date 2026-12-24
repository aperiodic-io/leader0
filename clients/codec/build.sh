#!/usr/bin/env bash
# Builds this crate's C ABI (src/abi.rs) for SDKs in other languages: codec.wasm
# beside the TypeScript SDK's gateway/codec.js, and the platform's shared library beside the Python
# SDK's extents.py, each with the licenses of what it links
# (THIRD-PARTY-NOTICES: change it with the crate's dependencies). Neither is committed: each SDK's ci.sh runs this before its tests, `npm pack`
# too (`prepack`), and `scripts/release.sh python-dists` for the wheel that carries the library.
#   clients/codec/build.sh
set -euo pipefail
# the SDKs' folder, clients/; typescript/ and python/ beside
cd "$(dirname "$0")/.."
root=$(git rev-parse --show-toplevel 2> /dev/null || pwd)
export CARGO_PROFILE_RELEASE_DEBUG=0 CARGO_PROFILE_RELEASE_STRIP=true CARGO_PROFILE_RELEASE_LTO=true \
  CARGO_PROFILE_RELEASE_CODEGEN_UNITS=1 CARGO_PROFILE_RELEASE_PANIC=abort CARGO_PROFILE_RELEASE_OPT_LEVEL=3
export RUSTFLAGS="--remap-path-prefix=$root=/leader0 --remap-path-prefix=${CARGO_HOME:-$HOME/.cargo}=/cargo"
target=$root/target/sdk-codec
# (this may be what installs the toolchain. An install that died partway leaves files that refuse
# every later one, `detected conflict: 'bin/cargo-clippy'`: on CI, once more from nothing)
if command -v rustup > /dev/null && ! rustup target add wasm32-unknown-unknown && [ "${CI:-}" = true ]; then
  rustup toolchain uninstall "$(sed -nE 's/^channel = "(.*)"$/\1/p' "$root/rust-toolchain.toml")"
  rustup target add wasm32-unknown-unknown
fi
# zstd-sys compiles libzstd's C for wasm32 with clang (gcc has no wasm32 target; Apple's clang
# neither: LLVM's from Homebrew has). On CI (GitHub's CI=true) this installs it with apt.
if ! command -v clang > /dev/null && [ "${CI:-}" = true ]; then
  o="-o Acquire::ForceIPv4=true -o Acquire::Retries=5 -o Acquire::http::Timeout=30"
  for i in 1 2 3 4 5; do
    sudo apt-get $o update -qq && sudo apt-get $o install -y -qq --no-install-recommends clang && break
    sleep $((i * 15))
  done
fi
command -v clang > /dev/null || { echo "build.sh: the wasm codec needs clang (apt install clang; brew install llvm)" >&2; exit 1; }
cargo rustc -q --locked --release --manifest-path codec/Cargo.toml --features abi --crate-type cdylib --target wasm32-unknown-unknown --target-dir "$target"
cp "$target/wasm32-unknown-unknown/release/leader0_codec.wasm" typescript/gateway/codec.wasm
cp codec/THIRD-PARTY-NOTICES typescript/gateway/codec.NOTICES
cargo rustc -q --locked --release --manifest-path codec/Cargo.toml --features abi --crate-type cdylib --target-dir "$target"
case "$(uname -s)" in
  Darwin) lib=libleader0_codec.dylib ;;
  *) lib=libleader0_codec.so ;;
esac
cp "$target/release/$lib" python/src/leader0_client/
cp codec/THIRD-PARTY-NOTICES python/src/leader0_client/libleader0_codec.NOTICES
