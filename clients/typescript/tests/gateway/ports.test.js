// Why: the live tests of several files run at once, each a process of its own, and each starts a
// node on a port it chose. Two that chose the same port (one asked the system for a free one, closed it,
// and another was given it) left a gateway talking to the other's node, which refused its token: the
// gateway answered 502 "a read of ... waits for a node that says its dedup window", for a test that had
// done nothing wrong. Each process takes its ports from a block of its own, below the system's own.
import test from 'node:test';
import assert from 'node:assert/strict';
import { portBlock, PORT_BLOCK } from './community.js';

test('the port blocks of processes that run together are disjoint, and below the ports the system hands out', () => {
  const seen = new Map();
  for (let pid = 4000; pid < 4000 + 100; pid++) {
    const [from, to] = portBlock(pid);
    assert.equal(to - from, PORT_BLOCK);
    assert.ok(from >= 20000 && to <= 32768, `${from}..${to}`);
    for (let p = from; p < to; p++) {
      assert.equal(seen.get(p), undefined, `port ${p} is pid ${seen.get(p)}'s and pid ${pid}'s`);
      seen.set(p, pid);
    }
  }
});
