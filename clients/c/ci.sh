#!/usr/bin/env bash
# The C and C++ SDKs' gate, as CI's clients job runs it (in this repository and in the public
# one): from the repository's root, with $LEADER0_NODE the node the acceptance scenarios run.
#   clients/c/ci.sh [build dir]
# Each step builds its own tree under the build dir (default: a temporary one):
#   san    clang, ASan and UBSan, warnings as errors: every C test (the corpus, props and models,
#          the client against fake nodes, the acceptance scenarios against real nodes)
#   min    gcc without TLS and zstd (libc alone): what does not need them
#   vg     valgrind's memcheck over the unit, property and client tests (test_follow for its memory
#          alone: its bounds on waits do not hold there)
#   cov    gcc --coverage over every C test: lines and branches of src/ at their floors
#   cpp    the C++ types, ASan and UBSan, their unit and acceptance tests
#   pkg    installed, a program built against it by pkg-config alone
#   fuzz   the libFuzzer targets, $C_FUZZ_SECONDS (default 30) each
set -euo pipefail
: "${LEADER0_NODE:?the leader0-node the acceptance scenarios run}"
here=$(cd "$(dirname "$0")" && pwd)
b=${1:-$(mktemp -d)}
# the floors: what the suites reach today (lines, branches of clients/c/src), so neither falls
LINE_FLOOR=90
BRANCH_FLOOR=70
werror=(-DCMAKE_C_FLAGS=-Werror -DCMAKE_CXX_FLAGS=-Werror)
step() { echo "::group::$1"; }
done_() { echo "::endgroup::"; }

step san
cmake -S "$here" -B "$b/san" -DLEADER0_SANITIZE=ON -DLEADER0_TLS=ON -DLEADER0_ZSTD=ON -DCMAKE_C_COMPILER=clang "${werror[@]}" > /dev/null
cmake --build "$b/san" -j"$(nproc)"
(cd "$b/san" && ctest --output-on-failure)
done_

step min
cmake -S "$here" -B "$b/min" -DLEADER0_TLS=OFF -DLEADER0_ZSTD=OFF -DCMAKE_C_COMPILER=gcc "${werror[@]}" > /dev/null
cmake --build "$b/min" -j"$(nproc)"
(cd "$b/min" && ctest --output-on-failure -E acceptance)
# (libc alone: no libssl, no libzstd)
! ldd "$b/min/test_wire" | grep -E 'libssl|libcrypto|libzstd'
done_

step vg
cmake -S "$here" -B "$b/vg" -DCMAKE_C_COMPILER=gcc -DCMAKE_BUILD_TYPE=Debug > /dev/null
cmake --build "$b/vg" -j"$(nproc)"
for t in test_wire test_props test_client test_follow test_lane; do
  L0_SLOW=1 valgrind --error-exitcode=9 --leak-check=full --errors-for-leak-kinds=definite,indirect -q "$b/vg/$t"
done
done_

step cov
cmake -S "$here" -B "$b/cov" -DLEADER0_COVERAGE=ON -DCMAKE_C_COMPILER=gcc > /dev/null
cmake --build "$b/cov" -j"$(nproc)"
(cd "$b/cov" && ctest --output-on-failure)
gcovr -r "$here" "$b/cov" --filter "$here/src/" --print-summary \
  --fail-under-line "$LINE_FLOOR" --fail-under-branch "$BRANCH_FLOOR" | tail -3
done_

step cpp
cmake -S "$here/../cpp" -B "$b/cpp" -DLEADER0_SANITIZE=ON -DCMAKE_C_COMPILER=clang -DCMAKE_CXX_COMPILER=clang++ "${werror[@]}" > /dev/null
cmake --build "$b/cpp" -j"$(nproc)"
(cd "$b/cpp" && ctest --output-on-failure)
done_

step pkg
cmake -S "$here" -B "$b/rel" -DLEADER0_TESTS=OFF -DBUILD_SHARED_LIBS=ON -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX="$b/prefix" > /dev/null
cmake --build "$b/rel" -j"$(nproc)" && cmake --install "$b/rel" > /dev/null
export PKG_CONFIG_PATH="$b/prefix/lib/pkgconfig:$b/prefix/lib64/pkgconfig"
cmake -S "$here/../cpp" -B "$b/relpp" -DBUILD_SHARED_LIBS=ON -DLEADER0_SYSTEM_C=ON -DLEADER0PP_TESTS=OFF -DCMAKE_PREFIX_PATH="$b/prefix" \
  -DCMAKE_INSTALL_PREFIX="$b/prefix" > /dev/null
cmake --build "$b/relpp" -j"$(nproc)"
cmake --install "$b/relpp" > /dev/null
cc -std=c11 -Wall -Werror "$here/examples/produce.c" -o "$b/produce" $(pkg-config --cflags --libs leader0-client)
c++ -std=c++17 -Wall -Werror "$here/../cpp/examples/tail.cpp" -o "$b/tail" $(pkg-config --cflags --libs leader0-client++)
(LD_LIBRARY_PATH="$b/prefix/lib:$b/prefix/lib64" "$b/produce" 2>&1 || true) | grep -q usage
done_

step fuzz
BUILD="$b/fuzz" "$here/fuzz/run.sh" "${C_FUZZ_SECONDS:-30}"
done_
