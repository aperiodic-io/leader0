#!/usr/bin/env bash
# Builds the libFuzzer targets (clang) and runs each for $1 seconds (default 60), from a corpus of
# the shared golden fixtures (clients/fixtures: every batch, frame and answer there), as CI's
# clients job runs it. A crash's input is left in clients/c/fuzz/crash-*.
#   clients/c/fuzz/run.sh [seconds] [target...]
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
secs=${1:-60}
shift || true
build=${BUILD:-$(mktemp -d)}
corpus=$build/corpus
cmake -S "$here/.." -B "$build" -DCMAKE_C_COMPILER=clang -DLEADER0_FUZZ=ON -DLEADER0_TESTS=OFF > /dev/null
cmake --build "$build" -j"$(nproc)" > /dev/null
# (the seeds: every hex string of the fixtures as bytes to the batch and frame targets, every
# control request and answer of wire.json as text to the json, answers and lane ones)
python3 - "$here/../../fixtures" "$corpus" <<'PY'
import hashlib, json, os, re, sys
fx, out = sys.argv[1:]
def put(target, b):
    d = os.path.join(out, target)
    os.makedirs(d, exist_ok=True)
    open(os.path.join(d, hashlib.sha1(b).hexdigest()[:16]), "wb").write(b)
def strings(v):
    if isinstance(v, str): yield v
    elif isinstance(v, dict): yield from (s for x in v.values() for s in strings(x))
    elif isinstance(v, list): yield from (s for x in v for s in strings(x))
for f in os.listdir(fx):
    if not f.endswith(".json"): continue
    for s in strings(json.load(open(os.path.join(fx, f)))):
        if re.fullmatch(r"(?:[0-9a-f]{2})+", s):
            put("batch", bytes.fromhex(s)); put("frame", b"\0" + bytes.fromhex(s))
        elif s.startswith("{"):
            put("json", s.encode()); put("answers", s.encode() + b"\0" + s.encode())
            put("lane", b"\4" + bytes(8) + s.encode())
PY
targets=("$@")
[ ${#targets[@]} -gt 0 ] || targets=(batch frame json answers lane)
for t in "${targets[@]}"; do
  echo "fuzz_$t: ${secs}s from $(ls "$corpus/$t" | wc -l) seeds"
  (cd "$here" && "$build/fuzz_$t" -max_total_time="$secs" -print_final_stats=1 "$corpus/$t" 2>&1 | grep -E 'stat::number_of_executed_units|ERROR|SUMMARY|crash-' || true)
  # (libFuzzer exits non-zero on a crash; the grep above hides it, so look for its file)
  if ls "$here"/crash-* > /dev/null 2>&1; then echo "fuzz_$t found a crash: $(ls "$here"/crash-*)"; exit 1; fi
done
