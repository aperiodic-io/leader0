#!/usr/bin/env bash
# The TypeScript client's gate, as CI's ts-native-client job runs it: from anywhere, with
# $LEADER0_NODE the leader0-node the acceptance scenarios run.
#   clients/typescript/ci.sh
# Steps:
#   codec   gateway/codec.wasm (clients/codec/build.sh: Rust, clang)
#   types   tsc --noEmit over src and tests (strict, no unused symbols, erasable syntax only)
#   build   dist/: ESM and .d.ts, as a publish would ship it
#   cov     every suite under Node (the corpus, props and models, the fuzz test, the client against
#           fake nodes, the acceptance scenarios against real nodes), with the coverage floors
#   fuzz    the decoders' fuzz test, $TS_FUZZ_ITERS inputs (default 200000)
#   bun     every suite under Bun, where it is installed
#   pkg     the package packed, and its dist imported as a consumer imports it
set -euo pipefail
: "${LEADER0_NODE:?the leader0-node the acceptance scenarios run}"
cd "$(dirname "$0")"
step() { echo "::group::$1"; }
done_() { echo "::endgroup::"; }

step deps
npm ci --no-audit --no-fund
done_

step codec
../codec/build.sh
done_

step types
npm run --silent typecheck
done_

step build
rm -rf dist && npm run --silent build
done_

step cov
# (the floors: lines and functions 90%, branches 85% of src/, over every suite; the conformance
# suite, clients/conformance, is in fixtures.test.ts and acceptance.test.ts)
npm run --silent coverage > coverage.txt 2>&1 || { cat coverage.txt; exit 1; }
sed -n '/start of coverage report/,/end of coverage report/p' coverage.txt
# (the gateway client, gateway/*.js, apart, so that neither side's floor hides the other's: its
# live tests are skipped here, and the floors are what runs without them)
node --test --experimental-test-coverage --test-coverage-include='gateway/*.js' --test-coverage-lines=75 \
  --test-coverage-functions=70 --test-coverage-branches=85 'tests/gateway/*.test.js' > coverage.txt 2>&1 || { cat coverage.txt; exit 1; }
sed -n '/start of coverage report/,/end of coverage report/p' coverage.txt
done_

step fuzz
FUZZ_ITERS="${TS_FUZZ_ITERS:-200000}" node --test tests/fuzz.test.ts
done_

step bun
if command -v bun > /dev/null; then
  bun test --timeout 120000 tests/
else
  echo "no bun: skipped"
fi
done_

step pkg
npm pack --dry-run 2>&1 | tee pack.txt | tail -3
grep -q 'dist/index.js' pack.txt && grep -q 'dist/index.d.ts' pack.txt
grep -q 'gateway/index.js' pack.txt && grep -q 'gateway/resumable-stream.d.ts' pack.txt && grep -q 'gateway/claude-agent-sdk.d.ts' pack.txt && grep -q 'gateway/langgraph.d.ts' pack.txt
grep -q 'gateway/codec.wasm' pack.txt && grep -q 'gateway/codec.NOTICES' pack.txt
node --input-type=module -e "
  const m = await import('$PWD/dist/index.js');
  for (const k of ['Client', 'Producer', 'Consumer', 'Tail', 'Follow', 'Owner', 'Cursor', 'Start', 'Codec', 'decodeBatch', 'encodeBatch', 'dedupKey', 'xxh3_64', 'RefusedError', 'OutcomeUnknownError', 'NotSentError'])
    if (!(k in m)) throw new Error('dist does not export ' + k);
  // (as a consumer names them: the package's own exports)
  const gateway = await import('@aperiodic-io/leader0-client/gateway');
  const resumable = await import('@aperiodic-io/leader0-client/resumable-stream');
  const store = await import('@aperiodic-io/leader0-client/claude-agent-sdk');
  const saver = await import('@aperiodic-io/leader0-client/langgraph');
  if (!('Leader0SessionStore' in store) || !('Leader0Saver' in saver) || !('Leader0' in gateway) || !('createResumableStreamContext' in resumable)) throw new Error('a gateway export is missing');
  console.log('dist exports ok');
"
rm -f pack.txt coverage.txt
done_
