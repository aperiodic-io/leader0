// Where appends go after a node did not settle one.
import assert from "node:assert/strict";
import { after, test } from "node:test";

import { Client } from "../src/index.ts";
import { K } from "../src/wire.ts";
import { FakeNode, ack } from "./fake.ts";

const nodes: FakeNode[] = [];
after(async () => {
  await Promise.all(nodes.map((n) => n.stop()));
});

// Why: a node cut off from its cluster, which its clients still reach, takes each append and
// answers nothing, or that it does not know, only after its timeout. Appends that begin at it
// must not each wait that out: the node that took one last takes the next.
for (const unknown of [false, true]) {
  test(`appends go on at the node that took the last one (cut node ${unknown ? "answers unknown" : "silent"})`, async () => {
    const cut = await FakeNode.start(() => (unknown ? { kind: K.Ack, body: ack(3) } : undefined));
    const well = await FakeNode.start((r) => (r.kind === K.Control ? { kind: K.ControlResp, body: '{"op":"nodes","nodes":[]}' } : { kind: K.Ack, body: ack(0) }));
    nodes.push(cut, well);
    const c = Client.connect([cut.addr, well.addr], "tok", { rpcTimeoutMs: 300, appendDeadlineMs: 1500 });
    const stream = "abcdefgh".split("").find((s) => c.preferred(s) === 0)!;
    const appends = () => cut.of(K.Append).length + cut.of(K.AppendMany).length;
    for (let i = 0; i < 4; i++) {
      await c.append(stream, "w", 1n, BigInt(i), [{ timeUs: 1n, payload: "x" }]);
    }
    assert.equal(appends(), 1);
    const sent = appends();
    assert.deepEqual(await c.appendMany([{ stream, writer: "w", epoch: 1n, firstSeq: 4n, events: [{ timeUs: 1n, payload: "x" }] }]), [null]);
    assert.equal(appends(), sent, "a frame too");
    const p = c.producer(stream, "p");
    for (let i = 0; i < 2; i++) {
      p.send(1n, "", "x");
      await p.sync();
    }
    assert.equal(appends(), sent, "a producer too");
    c.close();
  });
}

// Why: a writer's batches leave in sequence, and those waiting at a node that stops saying what
// became of them go to the one that took the first, not back to it.
test("a producer sends nothing back to the node it left, and nothing overtakes", async () => {
  let cut = false;
  const first = await FakeNode.start(() => ({ kind: K.Ack, body: ack(cut ? 3 : 0) }));
  const well = await FakeNode.start(() => ({ kind: K.Ack, body: ack(0) }));
  nodes.push(first, well);
  const c = Client.connect([first.addr, well.addr], "tok", { rpcTimeoutMs: 300, appendDeadlineMs: 1500 });
  const stream = "abcdefgh".split("").find((s) => c.preferred(s) === 0)!;
  const p = c.producer(stream, "p");
  const put = async () => {
    p.send(1n, "", "x");
    await p.flush();
  };
  const counts = () => [first.of(K.Append).length, well.of(K.Append).length];
  await put();
  await p.sync();
  cut = true;
  await put();
  await put();
  await p.sync();
  assert.deepEqual(counts(), [3, 2], "in flight");
  for (let i = 0; i < 2; i++) {
    await put();
    await p.sync();
  }
  assert.deepEqual(counts(), [3, 4], "after");
  c.close();
});

test("a healthy producer keeps sending when another append leaves its node", async () => {
  const first = await FakeNode.start(() => undefined);
  const well = await FakeNode.start(() => ({ kind: K.Ack, body: ack(0) }));
  nodes.push(first, well);
  const c = Client.connect([first.addr, well.addr], "tok", { rpcTimeoutMs: 1000, appendDeadlineMs: 3000 });
  const stream = "abcdefgh".split("").find((s) => c.preferred(s) === 0)!;
  const p = c.producer(stream, "p");
  p.send(1n, "", "x");
  await p.flush();
  // another append finds the node not answering
  await c.append(stream, "w", 1n, 0n, [{ timeUs: 1n, payload: "x" }]).catch(() => undefined);
  const before = well.of(K.Append).length;
  p.send(1n, "", "x");
  await p.flush();
  await new Promise((r) => setTimeout(r, 50));
  assert.deepEqual([first.of(K.Append).length, well.of(K.Append).length], [3, before], "held or moved");
  await p.sync();
  c.close();
});

test("a producer that never waits is not slowed to one batch at a time", async () => {
  const cut = await FakeNode.start(() => ({ kind: K.Ack, body: ack(3) }));
  const well = await FakeNode.start(() => ({ kind: K.Ack, body: ack(0) }));
  nodes.push(cut, well);
  const c = Client.connect([cut.addr, well.addr], "tok", { rpcTimeoutMs: 1000, appendDeadlineMs: 3000 });
  const stream = "abcdefgh".split("").find((s) => c.preferred(s) === 0)!;
  const p = c.producer(stream, "p");
  for (let i = 0; i < 200; i++) {
    p.send(1n, "", "x");
    await p.flush();
  }
  await new Promise((r) => setTimeout(r, 200));
  assert.equal(cut.of(K.Append).length, 200);
  await p.sync();
  c.close();
});
