// Where appends go after a node did not settle one: on at the node that took it, which answered the
// client last (a client's requests all go first to that one).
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
// must not each wait that out: the node that took one last takes the next, and a producer opened
// after asks it where its stream is, and sends there.
for (const unknown of [false, true]) {
  test(`appends go on at the node that took the last one (cut node ${unknown ? "answers unknown" : "silent"})`, async () => {
    const cut = await FakeNode.start(() => (unknown ? { kind: K.Ack, body: ack(3) } : undefined));
    const well = await FakeNode.start((r) => (r.kind === K.Control ? { kind: K.ControlResp, body: '{"op":"nodes","nodes":[]}' } : { kind: K.Ack, body: ack(0) }));
    nodes.push(cut, well);
    const c = Client.connect([cut.addr, well.addr], "tok", { rpcTimeoutMs: 300, appendDeadlineMs: 1500 });
    const stream = "s";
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

test("a producer that never waits is not slowed to one batch at a time", async () => {
  const cut = await FakeNode.start(() => ({ kind: K.Ack, body: ack(3) }));
  const well = await FakeNode.start(() => ({ kind: K.Ack, body: ack(0) }));
  nodes.push(cut, well);
  const c = Client.connect([cut.addr, well.addr], "tok", { rpcTimeoutMs: 1000, appendDeadlineMs: 3000 });
  const stream = "s";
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
