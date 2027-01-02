// The client against fake nodes in the process (tests/fake.ts): every ack status, a node's
// error, silence, a closed connection; AppendMany's acks; the producer's window; quorum reads;
// tails and follows; deletes; owners. What each test pins is what the Go client does.
import assert from "node:assert/strict";
import { after, describe, test } from "node:test";

import {
  Client,
  ClosedError,
  Codec,
  Cursor,
  NotSentError,
  OldProtocolError,
  OutcomeUnknownError,
  OwnerAnswerError,
  type Producer,
  ProtocolError,
  ReclaimError,
  RefusedError,
  RemoteError,
  Start,
  StillInFlightError,
  TimeoutError,
  decodeBatch,
  encodeBatch,
} from "../src/index.ts";
import { epochNow } from "../src/clock.ts";
import { K } from "../src/wire.ts";
import { FakeNode, ack, batches, deadPort, fakes, json, reply, type Req } from "./fake.ts";

const enc = new TextEncoder();
const dec = new TextDecoder();
const opts = { rpcTimeoutMs: 150, appendDeadlineMs: 600 };
const ev = (p: string, t = 1n) => ({ timeUs: t, payload: p });
const nodes: FakeNode[] = [];
const clients: Client[] = [];

async function cluster(n: number, handler?: (r: Req) => ReturnType<FakeNode["handler"]>): Promise<FakeNode[]> {
  const ns = await fakes(n, handler);
  nodes.push(...ns);
  return ns;
}

function client(ns: (FakeNode | string)[], o: object = opts, token = "tok"): Client {
  const c = Client.connect(
    ns.map((n) => (typeof n === "string" ? n : n.addr)),
    token,
    o,
  );
  clients.push(c);
  return c;
}

after(async () => {
  for (const c of clients) c.close();
  await Promise.all(nodes.map((n) => n.stop()));
});

/** An append's batch as a node reads it (u8 copies | batch). */
const batchOf = (r: Req) => decodeBatch(r.body.subarray(1));

describe("connect", () => {
  test("refuses an address that is not tcp:// or tls://, and no nodes", () => {
    assert.throws(() => Client.connect(["127.0.0.1:1"], "t"), /bad address/);
    assert.throws(() => Client.connect(["tcp://h"], "t"), /bad address/);
    assert.throws(() => Client.connect([], "t"), /no nodes/);
    const c = Client.connect(["tcp://[::1]:7000", "tls://node-1:7001"], "t");
    assert.equal(c.size, 2);
    c.close();
  });

  // Why: any node of a cell takes any request, so none is placed by a hash of its stream: a client
  // keeps one node, the one that answered it last, and asks the next only in place of one that failed.
  test("every request goes first to the node that answered last, of any stream; the next only for one that failed", async () => {
    const ns = await cluster(3, () => json({ op: "cursor", cursor: null }));
    const c = client(ns);
    const asked = () => ns.map((n) => n.ops("position").length);
    for (const s of ["raw.trades.x", "a", "c.kill", "s"]) await c.position(s, "g");
    assert.deepEqual(asked(), [4, 0, 0]);
    ns[0].handler = (r) => void r.sock.destroy();
    await c.position("s", "g");
    ns[0].handler = () => json({ op: "cursor", cursor: null });
    for (const s of ["raw.trades.x", "a"]) await c.position(s, "g");
    assert.deepEqual(asked(), [5, 3, 0]);
  });

  test("a node of an older peer protocol is refused, saying so, and nothing is retried as unknown", async () => {
    const [n] = await cluster(1, () => ({ kind: K.Ack, body: ack(0) }));
    n.proto = 8;
    const c = client([n]);
    await assert.rejects(c.append("s", "w", 1n, 0n, [ev("x")]), OldProtocolError);
    assert.equal(n.of(K.Append).length, 0);
  });

  test("a token the node does not take: not sent, saying the token", async () => {
    const [n] = await cluster(1, () => ({ kind: K.Ack, body: ack(0) }));
    n.token = "right";
    const c = client([n], opts, "wrong");
    const e = await c.append("s", "w", 1n, 0n, [ev("x")]).catch((x: unknown) => x);
    assert.ok(e instanceof NotSentError, String(e));
    assert.match((e as Error).message, /token/);
    assert.equal(n.of(K.Append).length, 0);
  });

  test("a node whose hello says no protocol (an empty ack) is an older node", async () => {
    const [n] = await cluster(1);
    n.proto = 0;
    await assert.rejects(client([n]).deletedBelow("s"), OldProtocolError);
  });

  test("a request after close fails closed", async () => {
    const [n] = await cluster(1, () => json({ op: "deleted", epoch: 0 }));
    const c = client([n]);
    assert.equal(await c.deletedBelow("s"), 0n);
    c.close();
    await assert.rejects(c.deletedBelow("s"), ClosedError);
    await assert.rejects(c.append("s", "w", 1n, 0n, [ev("x")]), ClosedError);
  });

  test("a node's error frame is a RemoteError with its text", async () => {
    const [n] = await cluster(1, () => ({ kind: K.Error, body: "no such thing" }));
    await assert.rejects(client([n]).deletedBelow("s"), (e: unknown) => e instanceof RemoteError && /no such thing/.test(e.message));
  });

  test("an answer that is not a control answer, or not JSON, is a ProtocolError", async () => {
    const [a] = await cluster(1, () => ({ kind: K.Ack, body: ack(0) }));
    await assert.rejects(client([a]).deletedBelow("s"), ProtocolError);
    const [b] = await cluster(1, () => ({ kind: K.ControlResp, body: "{not json" }));
    await assert.rejects(client([b]).deletedBelow("s"), ProtocolError);
    const [c] = await cluster(1, () => json({ op: "something" }));
    await assert.rejects(client([c]).deletedBelow("s"), ProtocolError);
  });

  test("a frame longer than a node may send closes the connection", async () => {
    const [n] = await cluster(1, (r) => {
      const h = new Uint8Array(13);
      new DataView(h.buffer).setUint32(0, (16 << 20) + 1, true);
      r.sock.write(h);
    });
    const e = await client([n]).deletedBelow("s").catch((x: unknown) => x);
    assert.ok(e instanceof Error && /frame length/.test(e.message), String(e));
  });
});

describe("append", () => {
  test("acked Ok or Duplicate on the first node: done, the batch's bytes as encoded", async () => {
    const ns = await cluster(3, (r) => ({ kind: K.Ack, body: ack(r.node === ns[0] ? 1 : 0) }));
    const c = client(ns);
    await c.append("s", "w", 7n, 3n, [ev("a"), { timeUs: 2n, key: "k", payload: "b" }]);
    const [r] = ns[0].of(K.Append);
    assert.equal(r.body[0], 2); // copies: two of three
    assert.deepEqual(r.body.subarray(1), encodeBatch("s", "w", 7n, 3n, [ev("a"), { timeUs: 2n, key: "k", payload: "b" }], Codec.None));
    await c.append("t", "w", 7n, 3n, [ev("a")], { copies: 3, codec: Codec.Zstd });
    const t = ns[0].of(K.Append).at(-1)!;
    assert.equal(t.body[0], 3);
    assert.equal(batchOf(t).events[0].stream, "t");
  });

  test("a conflict is refused, and not sent again", async () => {
    const ns = await cluster(2, () => ({ kind: K.Ack, body: ack(2) }));
    await assert.rejects(client(ns).append("s", "w", 1n, 0n, [ev("x")]), (e: unknown) => e instanceof RefusedError && e.reason === "conflict" && e.code === "L0_REFUSED");
    assert.equal(ns[0].of(K.Append).length + ns[1].of(K.Append).length, 1);
  });

  test("Unknown (fewer copies) is retried on the next node, the same bytes, and acked there", async () => {
    const ns = await cluster(3);
    const c = client(ns);
    const p = 0;
    for (const n of ns) n.handler = () => ({ kind: K.Ack, body: ack(n === ns[p] ? 3 : 0) });
    await c.append("s", "w", 1n, 0n, [ev("x")]);
    const next = ns[(p + 1) % 3].of(K.Append);
    assert.equal(next.length, 1);
    assert.deepEqual(next[0].body, ns[p].of(K.Append)[0].body);
  });

  test("refused after an attempt whose outcome was unknown: the outcome is unknown", async () => {
    const ns = await cluster(2);
    const c = client(ns);
    const p = 0;
    ns[p].handler = () => ({ kind: K.Ack, body: ack(3) });
    ns[1 - p].handler = () => ({ kind: K.Ack, body: ack(2) });
    await assert.rejects(c.append("s", "w", 1n, 0n, [ev("x")]), OutcomeUnknownError);
  });

  test("nodes that never answer: outcome unknown at the deadline, after backoff over every node", async () => {
    const ns = await cluster(2);
    const t0 = Date.now();
    await assert.rejects(client(ns).append("s", "w", 1n, 0n, [ev("x")]), OutcomeUnknownError);
    assert.ok(Date.now() - t0 >= 550);
    assert.ok(ns[0].of(K.Append).length >= 1 && ns[1].of(K.Append).length >= 1);
  });

  test("nodes that cannot be dialled: not sent, never unknown", async () => {
    const c = client([await deadPort(), await deadPort()]);
    await assert.rejects(c.append("s", "w", 1n, 0n, [ev("x")]), NotSentError);
  });

  test("a bad ack is retried, and an error frame is unknown", async () => {
    const ns = await cluster(2);
    const c = client(ns);
    const p = 0;
    ns[p].handler = () => ({ kind: K.Ack, body: Uint8Array.of(0) });
    ns[1 - p].handler = () => ({ kind: K.Ack, body: ack(0) });
    await c.append("s", "w", 1n, 0n, [ev("x")]);
    ns[p].handler = () => ({ kind: K.Error, body: "boom" });
    ns[1 - p].handler = () => ({ kind: K.Ack, body: ack(4) });
    // (a client that has not yet left the first node for the one that took the first append)
    await assert.rejects(client(ns).append("s", "w", 1n, 1n, [ev("x")]), OutcomeUnknownError);
  });

  test("a connection closed mid-append: retried on the next node", async () => {
    const ns = await cluster(2);
    const c = client(ns);
    const p = 0;
    ns[p].handler = (r) => {
      r.sock.destroy();
    };
    ns[1 - p].handler = () => ({ kind: K.Ack, body: ack(0) });
    await c.append("s", "w", 1n, 0n, [ev("x")]);
  });

  test("refuses what cannot be sent before sending it", async () => {
    const [n] = await cluster(1);
    const c = client([n]);
    await assert.rejects(c.append("", "w", 1n, 0n, [ev("x")]), /stream name/);
    await assert.rejects(c.append("s", "w".repeat(256), 1n, 0n, [ev("x")]), /writer name/);
    await assert.rejects(c.append("s", "w", 1n, 0n, []), /0 events/);
    await assert.rejects(c.append("s", "w", 1n, 0n, [ev("x".repeat(9 << 20))]), /too large/);
    await assert.rejects(c.append("s", "w", 1n, 0n, [{ timeUs: 1n, key: new Uint8Array(1025), payload: "" }]), /key/);
    await assert.rejects(c.append("s", "w", 1n, 0xffffffffffffffffn, [ev("x"), ev("y")]), /overflow/);
    assert.equal(n.seen.length, 0);
  });
});

describe("appendMany", () => {
  test("the batches in one AppendMany frame to the first node, an ack each; a bad one retried alone on the next", async () => {
    const ns = await cluster(2);
    const c = client(ns);
    const streams = ["a", "b", "c", "d", "e", "f"];
    for (const n of ns) {
      n.handler = (r) => {
        if (r.kind === K.Append) return { kind: K.Ack, body: ack(0) };
        // the second of each frame: Unknown (retried alone, on the next node), the third Conflict
        const v = new DataView(r.body.buffer);
        const acks: number[] = [];
        for (let at = 0, k = 0; at < r.body.length; k++) {
          acks.push(...ack(k === 1 ? 3 : k === 2 ? 2 : 0));
          at += 4 + v.getUint32(at, true);
        }
        return { kind: K.Ack, body: Uint8Array.from(acks) };
      };
    }
    const res = await c.appendMany(streams.map((s) => ({ stream: s, writer: "w", epoch: 1n, firstSeq: 0n, events: [ev(s)] })));
    streams.forEach((s, k) => {
      const r = res[k];
      if (k === 0 || k > 2) assert.equal(r, null, `${s}`);
      else if (k === 1) assert.equal(r, null, `${s}: retried and acked`);
      else assert.ok(r instanceof RefusedError && r.reason === "conflict", `${s}: ${String(r)}`);
    });
    assert.deepEqual(ns.map((n) => n.of(K.AppendMany).length), [1, 0]);
    assert.deepEqual(ns.map((n) => n.of(K.Append).length), [0, 1]);
  });

  test("an answer that is not an ack for each part fails the frame's parts, each retried alone", async () => {
    const ns = await cluster(1, (r) => ({ kind: K.Ack, body: r.kind === K.AppendMany ? ack(0) : ack(1) }));
    const c = client(ns);
    const res = await c.appendMany(["a", "b"].map((s) => ({ stream: s, writer: "w", epoch: 1n, firstSeq: 0n, events: [ev(s)] })));
    assert.deepEqual(res, [null, null]);
    assert.equal(ns[0].of(K.Append).length, 2);
  });

  test("a batch that cannot be encoded is told so, the others sent", async () => {
    const ns = await cluster(1, () => ({ kind: K.Ack, body: ack(0) }));
    const res = await client(ns).appendMany([
      { stream: "", writer: "w", epoch: 1n, firstSeq: 0n, events: [ev("x")] },
      { stream: "s", writer: "w", epoch: 1n, firstSeq: 0n, events: [ev("x")] },
    ]);
    assert.match(String(res[0]), /stream name/);
    assert.equal(res[1], null);
  });
});

describe("producer", () => {
  test("numbers its log from 0 at a new epoch; a flush does not wait; sync waits for every ack", async () => {
    let hold: (() => void)[] = [];
    const ns = await cluster(1, (r) => {
      if (r.kind === K.Control) return json({ op: "nodes", nodes: [{ id: 0, domain: "", addr: "" }] });
      hold.push(() => reply(r.sock, K.Ack, r.id, ack(0)));
    });
    const c = client(ns, { ...opts, appendDeadlineMs: 5000 });
    const p = c.producer("s", "w", { codec: Codec.None });
    const p2 = c.producer("s", "w");
    assert.ok(p2.epoch > p.epoch);
    p.send(1n, "id-1", "a");
    p.put(2n, "k", "b");
    assert.equal(p.isFull(), false);
    await p.flush();
    p.send(3n, "", "c");
    await p.flush();
    assert.equal(p.inFlight, 2);
    assert.equal(p.nextSeq, 3n);
    const synced = p.sync();
    while (hold.length < 2) await new Promise((r) => setTimeout(r, 5));
    for (const h of hold) h();
    hold = [];
    await synced;
    assert.equal(p.inFlight, 0);
    const [a, b] = ns[0].of(K.Append).map(batchOf);
    assert.deepEqual([a.firstSeq, a.count, b.firstSeq, b.count], [0n, 2, 2n, 1]);
    assert.equal(dec.decode(a.events[0].key), "id-1");
    assert.equal(a.epoch, p.epoch);
    await p.flush(); // (nothing buffered: nothing sent)
    assert.equal(ns[0].of(K.Append).length, 2);
  });

  test("sync alone sends what send buffered", async () => {
    const ns = await cluster(1, (r) => (r.kind === K.Append ? { kind: K.Ack, body: ack(0) } : json({ op: "nodes", nodes: [] })));
    const p = client(ns).producer("s", "w", { codec: Codec.None });
    p.send(1n, "id-1", "a");
    p.put(2n, "k", "b");
    await p.sync(); // (no flush: Rust's and Go's sync flush first)
    assert.equal(p.inFlight, 0);
    assert.equal(p.nextSeq, 2n);
    const all = ns[0].of(K.Append).map(batchOf);
    assert.deepEqual(all.map((b) => b.count), [2]);
  });

  test("an event sent while a flush waits is kept for the next, not numbered and dropped", async () => {
    const ns = await cluster(1, (r) => {
      if (r.kind === K.Append) return { kind: K.Ack, body: ack(0) };
      const j = json({ op: "nodes", nodes: [] }); // (the stream's nodes, answered late)
      setTimeout(() => reply(r.sock, j.kind, r.id, j.body), 100);
    });
    const p = client(ns).producer("s", "w", { codec: Codec.None });
    p.send(1n, "id-1", "x");
    const synced = p.sync();
    await new Promise((r) => setTimeout(r, 20));
    p.send(2n, "id-2", "y"); // (while sync's flush waits)
    await synced;
    await p.sync();
    const all = ns[0].of(K.Append).map(batchOf);
    assert.deepEqual(
      all.map((b) => [b.firstSeq, b.events.map((e) => dec.decode(e.payload))]),
      [
        [0n, ["x"]],
        [1n, ["y"]],
      ],
    );
    assert.equal(p.nextSeq, 2n);
  });

  test("a full window waits for its oldest before the next flush goes", async () => {
    const ns = await cluster(1, (r) => (r.kind === K.Append ? { kind: K.Ack, body: ack(0) } : json({ op: "nodes", nodes: [] })));
    const p = client(ns).producer("s", "w", { codec: Codec.None });
    for (let i = 0; i < 300; i++) {
      p.send(BigInt(i), `id-${i}`, `e${i}`);
      await p.flush();
      assert.ok(p.inFlight <= 128);
    }
    await p.sync();
    const all = ns[0].of(K.Append).map(batchOf);
    assert.equal(all.length, 300);
    assert.deepEqual(
      all.map((b) => b.firstSeq),
      all.map((_, i) => BigInt(i)),
    );
  });

  test("a full batch: isFull says to flush", async () => {
    const p = client(await cluster(1)).producer("s", "w");
    for (let i = 0; i < 4096; i++) p.send(1n, "", "");
    assert.equal(p.isFull(), true);
  });

  test("its home node killed with batches out: each sent again to the next node, its very bytes", async () => {
    const ns = await cluster(2);
    const c = client(ns, { ...opts, appendDeadlineMs: 3000 });
    const home = 0;
    ns[home].handler = (r) => (r.kind === K.Control ? json({ op: "nodes", nodes: [] }) : undefined);
    ns[1 - home].handler = () => ({ kind: K.Ack, body: ack(1) });
    const p = c.producer("s", "w", { codec: Codec.None });
    for (let i = 0; i < 5; i++) {
      p.send(1n, "", `e${i}`);
      await p.flush();
    }
    while (ns[home].of(K.Append).length < 5) await new Promise((r) => setTimeout(r, 5));
    ns[home].drop();
    await p.sync();
    assert.deepEqual(
      ns[1 - home].of(K.Append).map((r) => r.body),
      ns[home].of(K.Append).map((r) => r.body),
    );
  });

  test("a refused batch: it and every one after it in its epoch told refused; the producer goes on in a new epoch from 0", async () => {
    const ns = await cluster(1, (r) => {
      if (r.kind === K.Control) return json({ op: "nodes", nodes: [] });
      const b = batchOf(r);
      return { kind: K.Ack, body: ack(b.firstSeq === 1n && dec.decode(b.events[0].payload) === "e1" ? 2 : 0) };
    });
    const p = client(ns).producer("s", "w", { codec: Codec.None });
    const old = p.epoch;
    for (let i = 0; i < 3; i++) {
      p.send(1n, "", `e${i}`);
      await p.flush();
    }
    await assert.rejects(p.sync(), (e: unknown) => e instanceof RefusedError && e.reason === "conflict");
    assert.equal(p.inFlight, 0);
    assert.ok(p.epoch > old, `${p.epoch} after ${old}`);
    assert.equal(p.nextSeq, 0n);
    // (a conflict is no fence: its nodes are not asked for the writer's newest epoch)
    assert.equal(ns[0].ops("ends").length, 0);
    await p.sync(); // (nothing out: nothing to tell)
    p.send(1n, "", "more");
    p.send(1n, "", "and more");
    await p.flush();
    await p.sync();
    const last = batchOf(ns[0].of(K.Append).at(-1)!);
    assert.deepEqual([last.epoch, last.firstSeq, last.count], [p.epoch, 0n, 2]);
    assert.equal(p.nextSeq, 2n);
  });

  test("R18: refused by a node's fence, a producer goes past the newest epoch of its writer the nodes that answer name; a conflict, or no answer, leaves it to its clock", async () => {
    // Why: a node refuses a batch of an epoch below its writer's newest there (ack Rejected). A
    // producer that re-epoched to its own clock alone (max(clock, old + 1)) was refused for as
    // long as another producer of the writer name had a clock ahead of its own: hours, for a
    // clock that ran ahead by hours. Refused so, it asks the stream's nodes that answer
    // Control::Ends for its writer's newest epoch and goes past it (the Rust SDK's
    // a_producer_refused_goes_past_the_newest_epoch_its_writer_has; the CursorBound model in
    // crates/models/src/cursor.rs, NewestPlusOne). Another refusal, or no answer, leaves it to
    // its clock.
    const ahead = 1n << 62n; // (2116: a clock far ahead)
    const max = 0xffffffffffffffffn;
    let status = 4;
    const newest: Record<string, [string, bigint][]> = {
      a: [["w", ahead], ["other", max - 1n], ["x", 5n]],
      b: [["w", ahead + 5n]],
    };
    let bSays: "ends" | "silence" | "error" | "nodes" | "ack" = "ends";
    const ns = await cluster(2);
    const members = ns.map((n, i) => ({ id: i, domain: "", addr: n.addr }));
    ns.forEach((n, i) => {
      const me = i === 0 ? "a" : "b";
      n.handler = (r) => {
        if (r.kind === K.Append) return { kind: K.Ack, body: ack(status) };
        if (r.json?.op === "nodes") return json({ op: "nodes", nodes: members });
        if (r.json?.op !== "ends") return;
        assert.equal(r.json.stream, "s");
        if (me === "b" && bSays === "silence") return;
        if (me === "b" && bSays === "error") return { kind: K.Error, body: "no" };
        if (me === "b" && bSays === "nodes") return json({ op: "nodes", nodes: [] });
        if (me === "b" && bSays === "ack") return { kind: K.Ack, body: json({ op: "ends", ends: [], newest: [["w", max - 9n]] }).body };
        return json({ op: "ends", ends: [["w", 1n, 0n, 3n]], newest: newest[me] });
      };
    });
    const c = client(ns, { rpcTimeoutMs: 150, appendDeadlineMs: 2000 });
    const refused = async (p: Producer, reason: string) => {
      p.send(1n, "", "x");
      await p.flush();
      await assert.rejects(p.sync(), (e: unknown) => e instanceof RefusedError && e.reason === reason);
      assert.equal(p.nextSeq, 0n);
    };
    // (both nodes answer: past the larger of theirs, its own writer's alone)
    const p = c.producer("s", "w");
    const mine = p.epoch;
    await refused(p, "rejected");
    assert.equal(p.epoch, ahead + 6n);
    assert.equal(ns[0].ops("ends").length + ns[1].ops("ends").length, 2);
    // (and it goes on in it: the next batch at that epoch, from 0)
    status = 0;
    p.send(1n, "", "y");
    await p.flush();
    await p.sync();
    const sent = [...ns[0].of(K.Append), ...ns[1].of(K.Append)].map(batchOf).filter((b) => b.epoch === ahead + 6n);
    assert.deepEqual(sent.map((b) => b.firstSeq), [0n]);
    status = 4;
    // (one of them does not answer, errs, or answers with no Ends: past the one that answers)
    for (const says of ["silence", "error", "nodes", "ack"] as const) {
      bSays = says;
      const q = c.producer("s", "w");
      await refused(q, "rejected");
      assert.equal(q.epoch, ahead + 1n, says);
    }
    bSays = "ends";
    // (one the nodes name below its clock: the clock's)
    const x = c.producer("s", "x");
    await refused(x, "rejected");
    assert.ok(x.epoch > mine && x.epoch < ahead, `${x.epoch}`);
    // (a conflict is no fence: the clock's, the nodes not asked)
    const asked = ns[0].ops("ends").length + ns[1].ops("ends").length;
    status = 2;
    const k = c.producer("s", "w");
    await refused(k, "conflict");
    assert.ok(k.epoch > mine && k.epoch < ahead, `${k.epoch}`);
    assert.equal(ns[0].ops("ends").length + ns[1].ops("ends").length, asked);
    // (refused by the fence after an attempt of an outcome unknown: the outcome unknown, the
    // refusal's reason on it, and past the newest all the same, or its next batch is refused
    // too; refused by a conflict after one: the clock's)
    let tries = 0;
    let then = 4;
    for (const n of ns) {
      const h = n.handler;
      n.handler = (r) => (r.kind === K.Append ? { kind: K.Ack, body: ack(tries++ === 0 ? 3 : then) } : h(r));
    }
    const u = c.producer("s", "w");
    u.send(1n, "", "x");
    await u.flush();
    await assert.rejects(u.sync(), (e: unknown) => e instanceof OutcomeUnknownError && e.refused === "rejected");
    assert.equal(u.epoch, ahead + 6n);
    [tries, then] = [0, 2];
    const v = c.producer("s", "w");
    v.send(1n, "", "x");
    await v.flush();
    await assert.rejects(v.sync(), (e: unknown) => e instanceof OutcomeUnknownError && e.refused === "conflict");
    assert.ok(v.epoch > mine && v.epoch < ahead, `${v.epoch}`);
    // (no node answers at all: the clock's)
    const down = await cluster(1, (r) => {
      if (r.kind === K.Append) return { kind: K.Ack, body: ack(4) };
    });
    const d = client(down, { rpcTimeoutMs: 100, appendDeadlineMs: 2000 }).producer("s", "w");
    await refused(d, "rejected");
    assert.ok(d.epoch > mine && d.epoch < ahead, `${d.epoch}`);
    // (a client closed names none)
    const closed = client(ns);
    closed.close();
    assert.equal(await closed.newest("s", "w"), 0n);
  });

  test("R18: a producer's epoch past the newest is capped at u64's top", async () => {
    const max = 0xffffffffffffffffn;
    const ns = await cluster(1, (r) => {
      if (r.kind === K.Append) return { kind: K.Ack, body: ack(4) };
      if (r.json?.op === "ends") return json({ op: "ends", ends: [], newest: [["w", max]] });
      return json({ op: "nodes", nodes: [] });
    });
    const p = client(ns).producer("s", "w", { epoch: max - 1n });
    p.send(1n, "", "x");
    await p.flush();
    await assert.rejects(p.sync(), RefusedError);
    assert.equal(p.epoch, max);
  });

  test("the oldest unsettled at its deadline: still in flight, kept, and sent again by the next sync", async () => {
    let answer = false;
    const ns = await cluster(1, (r) => {
      if (r.kind === K.Control) return json({ op: "nodes", nodes: [] });
      if (answer) return { kind: K.Ack, body: ack(1) };
    });
    const p = client(ns, { rpcTimeoutMs: 100, appendDeadlineMs: 300 }).producer("s", "w", { codec: Codec.None });
    p.send(1n, "", "x");
    await p.flush();
    const e = await p.sync().catch((x: unknown) => x);
    assert.ok(e instanceof StillInFlightError && e.mayBeStored && e.code === "L0_OUTCOME_UNKNOWN", String(e));
    assert.equal(p.inFlight, 1);
    answer = true;
    await p.sync();
    assert.equal(p.inFlight, 0);
    const sent = ns[0].of(K.Append);
    assert.ok(sent.length >= 2);
    assert.ok(sent.every((r) => r.body.join() === sent[0].body.join()));
  });

  test("a producer of a log the caller numbers, and its home from the stream's nodes", async () => {
    const ns = await cluster(3);
    const c = client(ns);
    for (const n of ns) {
      n.handler = (r) =>
        r.kind === K.Control
          ? json({ op: "nodes", nodes: ns.map((m, i) => ({ id: i, domain: "", addr: m === n ? "" : m.addr })), dedup: [1000, 10] })
          : { kind: K.Ack, body: ack(0) };
    }
    const p = c.producer("s", "w", { epoch: 9n, nextSeq: 40n, codec: Codec.Lz4 });
    p.send(1n, "x".repeat(2000), "a");
    await p.flush();
    await p.sync();
    // (its home: the node that answered where its stream is, the first the client asks)
    const b = batchOf(ns[0].of(K.Append)[0]);
    assert.deepEqual([b.epoch, b.firstSeq, b.events[0].key.length], [9n, 40n, 16]);
  });
});

describe("reads", () => {
  const s1 = encodeBatch("s", "w", 1n, 0n, [ev("a"), ev("b")]);
  const s2 = encodeBatch("s", "w", 1n, 2n, [ev("c")]);

  test("a consumer reads from the beginning, moves its cursor past each batch, and is caught up only when enough nodes say so", async () => {
    const ns = await cluster(3);
    const c = client(ns);
    const reads = (n: FakeNode) => n.ops("read_cursor");
    for (const n of ns) {
      n.handler = (r) => {
        if (r.json?.op === "nodes") return json({ op: "nodes", nodes: ns.map((m, i) => ({ id: i, domain: "", addr: m.addr })) });
        const cur = r.json?.cursor as [string, number, number][];
        const at = cur.length ? cur[0][2] : 0;
        // only the node read first has s2
        if (n === ns[0]) return { kind: K.Batches, body: at === 0 ? batches(s1, s2) : batches() };
        return { kind: K.Batches, body: at === 0 ? batches(s1) : batches() };
      };
    }
    const r = await c.consumer("s", null, Start.beginning());
    const got = await r.poll(1 << 20);
    assert.deepEqual(got.map((e) => dec.decode(e.payload)), ["a", "b", "c"]);
    assert.equal(r.cursor.get("w", 1n), 3n);
    assert.deepEqual(await r.poll(1 << 20), []);
    // (caught up: two of three answered nothing past the cursor)
    assert.ok(ns.reduce((k, n) => k + reads(n).length, 0) >= 3);
  });

  // Why (ListChange rule asks_again, crates/models/src/lists.rs): copies raised while a consumer
  // keeps where a stream is, one "nothing more" of the nodes it kept ended a read that lacked a
  // batch the new nodes had acknowledged.
  test("a read is not caught up by the nodes it kept", async () => {
    const ns = await cluster(3);
    let on = 1;
    ns.forEach((n, i) => {
      n.handler = (r) => {
        if (r.json?.op === "nodes") return json({ op: "nodes", nodes: ns.slice(0, on).map((m, id) => ({ id, domain: "", addr: m.addr })) });
        const read = (r.json?.cursor as unknown[]).length;
        if (i === 1) return { kind: K.Error, body: enc.encode("down") };
        if (i === 0 && read === 0) return { kind: K.Batches, body: batches(encodeBatch("s", "a", 1n, 0n, [ev("a")])) };
        if (i === 2 && read === 1) return { kind: K.Batches, body: batches(encodeBatch("s", "b", 1n, 0n, [ev("b")])) };
        return { kind: K.Batches, body: batches() };
      };
    });
    const r = client(ns).consumerAt("s");
    const said = async () => (await r.poll(1 << 20)).map((e) => dec.decode(e.payload));
    assert.deepEqual(await said(), ["a"]);
    on = 3;
    assert.deepEqual(await said(), ["b"]);
    assert.deepEqual(await said(), []);
  });

  // Why: nodes that name each other as this client does not (inside a network, by a mapped port) say
  // which is themselves and no address of the others: it asks every node it has.
  test("nodes known by other names are asked", async () => {
    const ns = await cluster(3, (r) => {
      if (r.json?.op === "nodes") return json({ op: "nodes", nodes: ["", "tcp://in:1", "tcp://in:2"].map((addr, id) => ({ id, domain: "", addr })) });
      if (r.json?.op === "latest") return json({ op: "latest", entries: [], order: [], floor: 0 });
      return { kind: K.Batches, body: batches() };
    });
    const c = client(ns);
    assert.deepEqual(await c.consumerAt("s").poll(1024), []);
    assert.deepEqual(await c.latest("s"), []);
  });

  // Why (R11): copies raised onto a node this client was not given, it counted its quorum of the
  // nodes it knows: one "nothing more", or one node's newest values, was enough without a batch
  // the other two hold.
  test("a node the client was not given counts in the quorum", async () => {
    const ns = await cluster(3);
    ns.forEach((n, i) => {
      n.handler = (r) => {
        if (r.json?.op === "nodes") return json({ op: "nodes", nodes: ns.map((m, id) => ({ id, domain: "", addr: m.addr })) });
        if (i === 0) return { kind: K.Error, body: enc.encode("down") };
        if (r.json?.op === "latest") return json({ op: "latest", entries: [], order: [], floor: 0 });
        return { kind: K.Batches, body: batches() };
      };
    });
    const c = client(ns.slice(0, 2));
    await assert.rejects(c.consumerAt("s").poll(1024), /needs 2 nodes, 1 answered \(the stream has 3 nodes, and this client was given the addresses of 2\)/);
    await assert.rejects(c.latest("s"), /1 of the 2 nodes.*\(the stream has 3 nodes, and this client was given the addresses of 2\)/);
  });

  // The first three of `ns` hold the stream, and all say it is on `named`; those `down` and the
  // others answer no read. How many each is asked.
  const streamOfThree = (ns: FakeNode[], named: string[], down: number[] = []): number[] => {
    const asked = ns.map(() => 0);
    ns.forEach((n, i) => {
      n.handler = (r) => {
        if (r.json?.op === "nodes") return json({ op: "nodes", nodes: named.map((addr, id) => ({ id, domain: "", addr })) });
        asked[i]++;
        if (i > 2 || down.includes(i)) return { kind: K.Error, body: enc.encode("not this one") };
        if (r.json?.op === "latest") return json({ op: "latest", entries: [], order: [], floor: 0 });
        return { kind: K.Batches, body: batches() };
      };
    });
    return asked;
  };

  // Why (R11): a client that knew none of a stream's nodes by the name they give took the number of
  // addresses it was given for theirs. Of fewer, one "nothing more" was enough; of more, it waited
  // for nodes that do not hold the stream, and was never caught up.
  test("a stream's nodes are as many as they say, under any name", async () => {
    const named = ["tcp://in:0", "tcp://in:1", "tcp://in:2"];
    const ns = await cluster(5);
    streamOfThree(ns, named, [0]);
    const few = client(ns.slice(0, 2));
    await assert.rejects(few.consumerAt("s").poll(1024), /needs 2 nodes, 1 answered/);
    await assert.rejects(few.latest("s"), /1 of the 2 nodes/);
    const asked = streamOfThree(ns, named);
    const all = client(ns);
    assert.deepEqual(await all.consumerAt("s").poll(1024), []);
    assert.equal(asked[0] + asked[1] + asked[2], 2); // (and no more of them than must answer)
    assert.deepEqual(await all.latest("s"), []);
  });

  // Why: a client not given one of the stream's nodes asked every other node it had at each empty
  // poll, one after another: of a node slow to say it does not hold the stream, its timeout each.
  test("other nodes are asked only while too few answered", async () => {
    const ns = await cluster(5);
    const asked = streamOfThree(ns, [ns[0].addr, ns[1].addr, "tcp://in:2"]);
    assert.deepEqual(await client(ns).consumerAt("s").poll(1024), []);
    assert.deepEqual(asked, [1, 1, 0, 0, 0]);
  });

  test("a read that enough nodes do not answer fails, and does not say caught up", async () => {
    const ns = await cluster(3, () => undefined);
    const r = client(ns).consumerAt("s");
    await assert.rejects(r.poll(1024), TimeoutError);
  });

  test("a read's answer that does not read fails the poll, and moves nothing", async () => {
    const ns = await cluster(1, (r) => (r.json?.op === "nodes" ? json({ op: "nodes", nodes: [] }) : { kind: K.Batches, body: Uint8Array.of(9, 0, 0, 0, 1) }));
    const r = client(ns).consumerAt("s", new Cursor().set("w", 1n, 1n));
    await assert.rejects(r.poll(1024), ProtocolError);
    assert.equal(r.cursor.get("w", 1n), 1n);
  });

  test("a read answered with node times; events before the cursor in a batch are skipped", async () => {
    const timed = new Uint8Array(4 + 8 + 4 + s1.length);
    const v = new DataView(timed.buffer);
    v.setUint32(0, 1, true);
    v.setBigUint64(4, 123n, true);
    v.setUint32(12, s1.length, true);
    timed.set(s1, 16);
    const ns = await cluster(1, (r) => (r.json?.op === "nodes" ? json({ op: "nodes", nodes: [] }) : { kind: K.TimedBatches, body: timed }));
    const r = client(ns).consumerAt("s", new Cursor().set("w", 1n, 1n));
    const got = await r.poll(1024);
    assert.deepEqual(got.map((e) => [e.seq, dec.decode(e.payload)]), [[1n, "b"]]);
  });

  test("starts at the end, a time, or a group's committed position; commits and rewinds a generation", async () => {
    const ns = await cluster(1);
    let committed: Record<string, unknown> | undefined;
    ns[0].handler = (r) => {
      const op = r.json?.op;
      if (op === "cursor_at") return json({ op: "cursor", cursor: [["w", 1, r.json?.time_ms === 18446744073709551615n ? 9 : 4]] });
      if (op === "position") return json(committed ? { op: "cursor", cursor: committed.cursor, generation: committed.generation ?? 0 } : { op: "cursor", cursor: null });
      if (op === "commit") {
        committed = r.json;
        return json({ op: "committed" });
      }
      if (op === "nodes") return json({ op: "nodes", nodes: [{ id: 0, domain: "", addr: "" }] });
      return { kind: K.Batches, body: batches() };
    };
    const c = client(ns);
    // (JSON.parse in the fake loses u64 precision: a time it compares by its text)
    ns[0].handler = ((h) => (r: Req) => {
      if (r.json?.op === "cursor_at") return json({ op: "cursor", cursor: [["w", 1, /18446744073709551615/.test(r.text) ? 9 : 4]] });
      return h(r);
    })(ns[0].handler);
    assert.equal((await c.consumer("s", null, Start.end())).cursor.get("w", 1n), 9n);
    assert.equal((await c.consumer("s", null, Start.atTime(5n))).cursor.get("w", 1n), 4n);
    assert.equal(await c.position("s", "g"), null);
    const fresh = await c.consumer("s", "g", Start.committed(Start.end()));
    assert.equal(fresh.cursor.get("w", 1n), 9n);
    await fresh.commit();
    assert.deepEqual(committed?.cursor, [["w", 1, 9]]);
    assert.equal(committed?.generation, undefined);
    const again = await c.consumer("s", "g", Start.committed(Start.beginning()));
    assert.equal(again.cursor.get("w", 1n), 9n);
    await c.rewind("s", "g", new Cursor().set("w", 1n, 2n));
    assert.equal(committed?.generation, 1);
    assert.equal((await c.position("s", "g"))?.get("w", 1n), 2n);
    await assert.rejects(c.consumerAt("s").commit(), /no group/);
    await assert.rejects(c.consumer("s", null, Start.committed(Start.beginning())), /group/);
  });

  test("a start whose node list is refused raises that refusal", async () => {
    const [n] = await cluster(1);
    n.handler = () => ({ kind: K.Error, body: enc.encode("forbidden") });
    await assert.rejects(client([n]).consumer("s", null, Start.end()), (e) => e instanceof RemoteError && /forbidden/.test(e.message));
  });

  // Why: nodes that name each other as this client does not match none of its addresses, so every
  // one it has is a candidate, and any of them may not be the stream's.
  test("a start with more addresses than the stream has nodes asks as many as those", async () => {
    const ns = await cluster(5);
    ns.forEach((n, i) => {
      n.handler = (r) => {
        if (r.json?.op === "nodes") return json({ op: "nodes", nodes: [0, 1, 2].map((id) => ({ id, domain: "", addr: `tcp://in:${id}` })) });
        return i < 2 ? json({ op: "cursor", cursor: [] }) : { kind: K.Error, body: enc.encode("no") };
      };
    });
    await assert.rejects(client(ns).consumer("s", null, Start.end()), RemoteError);
  });

  // Why (crates/models/src/start_time.rs, MC_start_one_node): a node that holds nothing of the
  // stream, or not its last batches, answers a time with less than the others, and a reader that
  // asked it alone read events logged before that time. Enough of the stream's nodes are asked and
  // the furthest taken, wherever the node behind is, for the end too; with too few that answer,
  // opening fails rather than starting anywhere.
  test("a reader starts at a time past what a node behind missed", async () => {
    const held = { cursor: [["a", 1, 7], ["b", 1, 3]] };
    const none = { cursor: [] };
    const open = async (answers: (object | null)[], given = 3, said = true) => {
      const ns = await cluster(3);
      ns.forEach((n, i) => {
        n.handler = (r) => {
          if (r.json?.op === "nodes" && said) return json({ op: "nodes", nodes: ns.map((m, id) => ({ id, domain: "", addr: m.addr })) });
          if (r.json?.op === "nodes") return json({ op: "nodes", nodes: [] });
          return answers[i] === null ? { kind: K.Error, body: enc.encode("no") } : json({ op: "cursor", ...answers[i] });
        };
      });
      const c = client(ns.slice(0, given));
      return [await c.consumer("s", null, Start.atTime(5n)), await c.consumer("s", null, Start.end())];
    };
    const past = [["a", 1, 9], ["b", 1, 3]];
    // (the last two: one that lacks what others logged since, and one whose retention took it)
    const odd = [none, { cursor: [["a", 1, 2]] }, null, { cursor: past, gaps: [["a", 1, 7]] }, { cursor: past, taken: [["a", 1, 9]] }];
    for (const behind of odd) {
      for (let i = 0; i < 3; i++) {
        for (const r of await open([0, 1, 2].map((k) => (k === i ? behind : held)))) {
          assert.deepEqual([r.cursor.get("a", 1n), r.cursor.get("b", 1n)], [7n, 3n], `node ${i} behind`);
        }
      }
    }
    // (no node says where the stream is: an error)
    await assert.rejects(open([held, held, held], 3, false), /where a reader of s starts/);
    // (a client given two of the stream's three nodes asks both)
    for (const answers of [[none, held, held], [held, none, held]]) {
      for (const r of await open(answers, 2)) assert.equal(r.cursor.get("a", 1n), 7n);
    }
    await assert.rejects(open([held, null, held], 2), RemoteError);
    // (one address of three is not enough of them, however well it answers)
    await assert.rejects(open([held, held, held], 1), /given the addresses of 1/);
    // (and it says how the others are named, to be spelled so)
    await assert.rejects(open([held, held, held], 1), /as the nodes name themselves: tcp:\/\/[^,]+, tcp:\/\/[^,]+, tcp:\/\//);
    // (a refusal is told as one: a caller does not try again)
    await assert.rejects(open([held, null, null]), RemoteError);
    await assert.rejects(open([held, { cursor: 7 }, { cursor: 7 }]), ProtocolError);
  });

  // Why: a node of a cell answers a position after a barrier with its leader, so one answer holds
  // every acknowledged commit: a reopen reads one node, the first that answers, where the mesh read
  // n - 1 of n and joined them. A node down is passed over.
  test("a reopen reads the position of one node, the first that answers, past one that is down", async () => {
    const at = { op: "cursor", cursor: [["w", 1, 18]], generation: 2 };
    const ns = await cluster(3, () => json(at));
    const asked = () => ns.reduce((k, n) => k + n.ops("position").length, 0);
    for (const given of [ns, [await deadPort(), ...ns.slice(1)], [ns[0].addr, await deadPort(), ns[2].addr]]) {
      const c = client(given);
      const before = asked();
      const r = await c.consumer("s", "g", Start.committed(Start.beginning()));
      assert.equal(r.cursor.get("w", 1n), 18n);
      assert.equal(asked() - before, 1, "one node asked for a reopen");
      assert.equal((await c.position("s", "g"))?.get("w", 1n), 18n);
      assert.equal(asked() - before, 2, "and one for a position");
    }
  });

  // Why: generations past 2^53 are told apart, and a position is read as its node answers it.
  test("a position is one node's answer, its generation a u64, and a rewind commits the one after", async () => {
    let commit = "";
    const [n] = await cluster(1, (r) => {
      if (r.json?.op === "commit") {
        commit = r.text;
        return json({ op: "committed" });
      }
      return { kind: K.ControlResp, body: enc.encode('{"op":"cursor","cursor":[["w",2,18446744073709551615]],"generation":9007199254740993}') };
    });
    const c = client([n]);
    assert.deepEqual((await c.position("s", "g"))?.toJSON(), [["w", "2", "18446744073709551615"]]);
    await c.rewind("s", "g");
    assert.match(commit, /"generation":9007199254740994\}/);
    const [other] = await cluster(1, () => json({ op: "committed" }));
    await assert.rejects(client([other]).position("s", "g"), (e) => e instanceof ProtocolError && /unexpected answer to the position/.test(e.message));
  });

  test("latest merges enough nodes' answers: each key's newest, none below the floor", async () => {
    const ns = await cluster(3);
    const answers = [
      { op: "latest", entries: [[[107, 49], [1]], [[107, 50], [2]]], order: [[5, "w", 3, 0], [1, "w", 1, 1]], floor: 2 },
      { op: "latest", entries: [[[107, 49], [9]], [[107, 51], [3]]], order: [[6, "w", 3, 2], [1, "w", 3, 3]], floor: 0 },
      { op: "latest", entries: [], order: [], floor: 0 },
    ];
    ns.forEach((n, i) => (n.handler = (r) => (r.json?.op === "nodes" ? json({ op: "nodes", nodes: ns.map((m) => ({ id: 0, domain: "", addr: m.addr })) }) : json(answers[i]))));
    const c = client(ns);
    const got = await c.latest("s");
    assert.ok(got.length >= 1);
    for (const e of got) assert.notEqual(dec.decode(e.key), "k2"); // (epoch 1, below a floor of 2) when the first answered
  });

  test("streams are listed page by page", async () => {
    const ns = await cluster(1, (r) =>
      json(r.json?.after === "" ? { op: "streams", names: ["a.1", "a.2"], more: true } : { op: "streams", names: ["a.3"], more: false }),
    );
    assert.deepEqual(await client(ns).streams("a."), ["a.1", "a.2", "a.3"]);
  });
});

describe("delete", () => {
  test("sent to the first node; its answer the floor", async () => {
    const ns = await cluster(2, (r) => json({ op: "deleted", epoch: r.json?.op === "delete" ? 77 : 0 }));
    const c = client(ns);
    assert.equal(await c.delete("s"), 77n);
    assert.equal(ns[0].ops("delete").length, 1);
    assert.equal(ns[1].ops("delete").length, 0);
  });

  test("its node cannot be dialled: sent to the next, which was sent nothing before", async () => {
    const [n] = await cluster(1, (r) => json({ op: "deleted", epoch: r.json?.op === "delete" ? 5 : 0 }));
    const dead = await deadPort();
    for (const order of [
      [dead, n.addr],
      [n.addr, dead],
    ]) {
      assert.equal(await client(order).delete("s"), 5n);
    }
  });

  test("sent and not answered: outcome unknown, unless the floor rose meanwhile", async () => {
    const ns = await cluster(2);
    const c = client(ns);
    const p = 0;
    let floor = 3;
    ns[p].handler = () => undefined;
    ns[1 - p].handler = () => json({ op: "deleted", epoch: floor });
    await assert.rejects(c.delete("s"), (e: unknown) => e instanceof OutcomeUnknownError && /deleted below 3/.test(e.message));
    ns[p].handler = () => {
      floor = 9;
    };
    assert.equal(await c.delete("s"), 9n);
    assert.equal(ns[1 - p].ops("delete").length, 0);
  });
});

describe("tail and follow", () => {
  const b = (seq: bigint, p: string) => encodeBatch("s", "w", 1n, seq, [ev(p)]);

  test("a tail gets each push past its cursor, times out open, and ends with its connection", async () => {
    const ns = await cluster(1, (r) => {
      if (r.kind !== K.Subscribe) return;
      reply(r.sock, K.Push, r.id, new Uint8Array());
      setTimeout(() => {
        reply(r.sock, K.Push, r.id, b(0n, "a"));
        reply(r.sock, K.Push, r.id, b(0n, "a")); // (again: nothing new past the cursor)
        reply(r.sock, K.Push, r.id, b(1n, "b"));
        reply(r.sock, 99, r.id + 1, new Uint8Array());
      }, 20);
    });
    const c = client(ns);
    const t = await c.tail("s");
    assert.deepEqual(JSON.parse(ns[0].of(K.Subscribe)[0].text), { stream: "s", cursor: [] });
    const got: string[] = [];
    while (got.length < 2) for (const e of await t.next(1000)) got.push(dec.decode(e.payload));
    assert.deepEqual(got, ["a", "b"]);
    assert.equal(t.cursor.get("w", 1n), 2n);
    await assert.rejects(t.next(30), TimeoutError);
    ns[0].drop();
    await assert.rejects(t.next(1000), (e: unknown) => e instanceof Error && !(e instanceof TimeoutError));
    await assert.rejects(t.next(10), ClosedError);
    t.close();
  });

  test("a tail refused by every node fails, saying so; one ended by an error frame says why", async () => {
    const ns = await cluster(1, () => ({ kind: K.Error, body: "not here" }));
    await assert.rejects(client(ns).tail("s"), /not here/);
    const [m] = await cluster(1, (r) => {
      reply(r.sock, K.Push, r.id, new Uint8Array());
      reply(r.sock, K.Error, r.id, "moved");
    });
    const t = await client([m]).tail("s", new Cursor().set("w", 1n, 5n));
    await assert.rejects(t.next(1000), /moved/);
  });

  test("a follow of a set: one connection, to the first node, changes answered, members as answered", async () => {
    const ns = await cluster(2, (r) => {
      if (r.kind !== K.SubscribeMany) return;
      const add = (r.json?.add as string[]) ?? [];
      const remove = (r.json?.remove as string[]) ?? [];
      reply(r.sock, K.ControlResp, r.id, JSON.stringify({ added: add.filter((s) => s !== "bad"), removed: remove, refused: add.includes("bad") ? [["bad", "no"]] : [] }));
      for (const s of add) if (s !== "bad") reply(r.sock, K.Push, r.id, encodeBatch(s, "w", 1n, 0n, [ev(s)]));
    });
    const c = client(ns);
    const streams = ["x.0", "x.1", "x.2", "x.3", "x.4"];
    const f = await c.follow(streams);
    const seen = new Set<string>();
    let added = 0;
    while (seen.size < streams.length || added < streams.length) {
      const n = await f.next(1000);
      if ("changed" in n) added += n.changed.added.length;
      else for (const e of n.events) seen.add(e.stream);
    }
    assert.deepEqual(f.members(), streams);
    assert.deepEqual(ns.map((n) => n.of(K.SubscribeMany).length), [1, 0]);
    await f.change(["bad", "y"], ["x.0"]);
    let refused: [string, string][] = [];
    let removed: string[] = [];
    for (;;) {
      const n = await f.next(200).catch((e: unknown) => {
        if (e instanceof TimeoutError) return undefined;
        throw e;
      });
      if (!n) break;
      if ("changed" in n) {
        refused = refused.concat(n.changed.refused);
        removed = removed.concat(n.changed.removed);
      }
    }
    assert.deepEqual(refused, [["bad", "no"]]);
    assert.deepEqual(removed, ["x.0"]);
    assert.deepEqual(f.members(), ["x.1", "x.2", "x.3", "x.4", "y"]);
    await assert.rejects(f.next(30), TimeoutError);
    for (const n of ns) n.drop();
    await assert.rejects(f.next(1000), (e: unknown) => !(e instanceof TimeoutError));
    await assert.rejects(f.next(10), ClosedError);
    await assert.rejects(f.change(["z"], []), ClosedError);
    f.close();
  });

  test("an empty follow is one part, filled by a change", async () => {
    const ns = await cluster(1, (r) => {
      if (r.kind === K.SubscribeMany) reply(r.sock, K.ControlResp, r.id, JSON.stringify({ added: r.json?.add ?? [], removed: [], refused: [] }));
    });
    const f = await client(ns).follow([]);
    await f.change(["q"], []);
    let n = await f.next(1000);
    while (!("changed" in n) || n.changed.added.length === 0) n = await f.next(1000);
    assert.deepEqual(f.members(), ["q"]);
    f.close();
    await assert.rejects(client([await deadPort()]).follow(["s"]), NotSentError);
    // (its first node down: on the next, which is its client's first from then on)
    const next = client([await deadPort(), ns[0].addr]);
    const g = await next.follow(["q"]);
    assert.equal(next.first(), 1);
    g.close();
  });
});

describe("owner", () => {
  const owner = (head: object | string, tail: Uint8Array = new Uint8Array()) => {
    const h = enc.encode(typeof head === "string" ? head : JSON.stringify(head));
    const b = new Uint8Array(4 + h.length + tail.length);
    new DataView(b.buffer).setUint32(0, h.length, true);
    b.set(h, 4);
    b.set(tail, 4 + h.length);
    return { kind: K.Owner, body: b };
  };
  const head = (r: Req) => JSON.parse(dec.decode(r.body.subarray(4, 4 + new DataView(r.body.buffer).getUint32(0, true)))) as Record<string, unknown>;

  test("claims, appends at the number expected, checkpoints, hands off, reads and is told", async () => {
    let len = 0;
    const ns = await cluster(1, (r) => {
      const h = head(r);
      switch (h.op) {
        case "claim":
          return owner({ is: "claimed", epoch: h.epoch, len: 0, ckpt: null });
        case "append": {
          assert.equal(h.expect, len);
          const b = decodeBatch(r.body.subarray(4 + new DataView(r.body.buffer).getUint32(0, true)));
          assert.equal(b.writer, "__owner");
          const seq = len;
          len += b.events.length;
          return owner({ is: "stored", seq });
        }
        case "read":
          return owner({ is: "events" }, encodeBatch("s", "__owner", 1n, 0n, [ev("a0")]));
        case "control":
          return owner('{"is":"control","ckpt":[3,{"pos":3,"big":18446744073709551615}],"handoff":[4,77,"b","rolling"]}');
        case "current":
          return owner({ is: "current" });
      }
    });
    const c = client(ns);
    const o = await c.own("s");
    assert.equal(o.len, 0n);
    assert.equal(await o.append([ev("a"), ev("b")]), 0n);
    assert.equal(await o.checkpoint(4n, '{"pos":2}'), 2n);
    assert.equal(o.checkpointSeq, 2n);
    assert.equal(await o.handoff(5n, "b", "rolling"), 3n);
    assert.equal(o.len, 4n);
    assert.equal(dec.decode((await o.read(0n, 1024))[0].payload), "a0");
    await o.told();
    const ck = await o.readCheckpoint();
    assert.equal(ck?.seq, 3n);
    assert.equal(ck?.state, '{"pos":3,"big":18446744073709551615}'); // (a u64 kept exact)
    assert.deepEqual(await o.lastHandoff(), { seq: 4n, from: 77n, to: "b", note: "rolling" });
    await assert.rejects(o.append([{ timeUs: 1n, key: "k", payload: "x" } as never]), /key/);
    await assert.rejects(o.checkpoint(1n, "{not json"), /JSON/);
  });

  test("fenced: refused, saying by whom, and nothing stored; reclaim is the node's answer", async () => {
    const ns = await cluster(1, (r) => {
      const h = head(r);
      if (h.op === "claim") return owner({ is: "claimed", epoch: h.epoch, len: 5, ckpt: 2 });
      if (h.op === "append") return owner({ is: "refused", code: "fenced", at: 99, why: "newer" });
      return owner({ is: "refused", code: "reclaim", at: 0, why: "restarted" });
    });
    const o = await client(ns).takeover("s", 7n);
    assert.deepEqual([o.epoch, o.len, o.checkpointSeq], [7n, 5n, 2n]);
    await assert.rejects(o.append([ev("x")]), (e: unknown) => e instanceof RefusedError && e.reason === "fenced" && e.epoch === 99n);
    await assert.rejects(o.read(0n, 1), (e: unknown) => e instanceof ReclaimError && e instanceof OwnerAnswerError && e.answer === "reclaim");
    await assert.rejects(o.append([ev("x")]), RefusedError); // (refused: not poisoned)
  });

  test("an append its node took and did not answer: outcome unknown, and none after it until taken over again", async () => {
    let silent = false;
    const ns = await cluster(1, (r) => {
      const h = head(r);
      if (h.op === "claim") return owner({ is: "claimed", epoch: h.epoch, len: 0, ckpt: null });
      if (silent) return;
      return owner({ is: "refused", code: "unknown", at: 0, why: "lost" });
    });
    const c = client(ns);
    const o = await c.own("s");
    await assert.rejects(o.append([ev("x")]), OutcomeUnknownError);
    silent = true;
    const o2 = await c.own("s");
    await assert.rejects(o2.append([ev("x")]), OutcomeUnknownError);
    await assert.rejects(o2.append([ev("y")]), (e: unknown) => e instanceof OutcomeUnknownError && /earlier/.test(e.message));
    assert.equal(ns[0].seen.filter((r) => head(r).op === "append").length, 2);
  });

  test("its node cannot be dialled: the next takes the request, sent nothing before", async () => {
    const [n] = await cluster(1, (r) => owner({ is: "claimed", epoch: head(r).epoch, len: 0, ckpt: null }));
    const o = await client([await deadPort(), n.addr]).own("s");
    assert.equal(o.len, 0n);
    await assert.rejects(client([await deadPort()]).own("s"), NotSentError);
  });

  // The epoch a claim carries, exact (JSON.parse reads a u64 as a double).
  const claimEpoch = (r: Req): bigint => {
    const t = dec.decode(r.body.subarray(4, 4 + new DataView(r.body.buffer).getUint32(0, true)));
    return BigInt(/"epoch":(\d+)/.exec(t)![1]);
  };
  const fencedAt = (at: bigint) => owner(`{"is":"refused","code":"fenced","at":${at},"why":"w"}`);

  test("fenced above the clock: claimed again once, past the fence, and that answer is the answer", async () => {
    // Why: an owner whose clock ran ahead fenced the nodes at an epoch the clock of the owner
    // after it does not reach, and every claim of the later owner was refused until its clock
    // caught up. Refused Fenced(f) at an epoch below f, own claims again, once, at
    // max(clock, f + 1) (the OwnedClockAhead model in crates/models/src/owned.rs, past_fence).
    const ahead = epochNow() + 3_600_000_000_000n; // an hour ahead
    const claims: bigint[] = [];
    const ns = await cluster(1, (r) => {
      const e = claimEpoch(r);
      claims.push(e);
      return e < ahead ? fencedAt(ahead) : owner(`{"is":"claimed","epoch":${e},"len":0,"ckpt":null}`);
    });
    const o = await client(ns).own("s");
    assert.equal(o.epoch, ahead + 1n);
    assert.equal(claims.length, 2);
    assert.ok(claims[0] < ahead, "the first claim was the clock's");
    // a node that fences the second claim too (a newer owner is there): refused, not claimed
    // again
    const again: bigint[] = [];
    const [m] = await cluster(1, (r) => {
      again.push(claimEpoch(r));
      return fencedAt(0xffffffffffffffffn);
    });
    await assert.rejects(client([m]).own("s"), (e: unknown) => e instanceof RefusedError && e.reason === "fenced" && e.epoch === 0xffffffffffffffffn);
    assert.equal(again.length, 2, "claimed again once");
  });

  test("a claim past the fence taken but its answer lost: the transport retry claims newer than it, not at the bare clock", async () => {
    // Why: after the claim past the fence, the retry went back to the clock, below the claim just
    // made (taken by the nodes, its answer lost): refused Fenced(its own epoch), with no other
    // owner. A retried claim must be newer than the lost one (owner_rpc.rs, Claim).
    const ahead = epochNow() + 3_600_000_000_000n;
    const claims: bigint[] = [];
    let fence = 0n;
    const ns = await cluster(2, (r) => {
      const e = claimEpoch(r);
      claims.push(e);
      if (e <= fence) return fencedAt(fence);
      if (claims.length === 1) {
        fence = ahead;
        return fencedAt(ahead);
      }
      fence = e; // the node takes the claim
      if (claims.length === 2) {
        r.sock.destroy(); // and its answer is lost
        return undefined;
      }
      return owner(`{"is":"claimed","epoch":${e},"len":0,"ckpt":null}`);
    });
    const o = await client(ns).own("s");
    assert.equal(claims.length, 3);
    assert.ok(claims[0] < ahead, "the first claim was the clock's");
    assert.equal(claims[1], ahead + 1n);
    assert.ok(claims[2] > ahead + 1n, `${claims[2]}`);
    assert.equal(o.epoch, claims[2]);
  });

  test("an answer naming a fence below the claim is not claimed past", async () => {
    // Why: a node refuses a claim only at epoch <= its fence, so it never says this; if one did,
    // the guard in fencedAbove keeps own from claiming past it: the answer.
    const claims: bigint[] = [];
    const [n] = await cluster(1, (r) => {
      claims.push(claimEpoch(r));
      return fencedAt(9n);
    });
    await assert.rejects(client([n]).own("s"), (e: unknown) => e instanceof RefusedError && e.reason === "fenced" && e.epoch === 9n);
    assert.equal(claims.length, 1);
  });

  test("an owner's answer that does not read is a ProtocolError", async () => {
    const [n] = await cluster(1, () => ({ kind: K.Owner, body: Uint8Array.of(200, 0, 0, 0) }));
    await assert.rejects(client([n]).takeover("s", 1n), ProtocolError);
    const [m] = await cluster(1, () => owner({ is: "stored", seq: 1 }));
    await assert.rejects(client([m]).takeover("s", 1n), ProtocolError);
  });

  // Why (one malformed answer per check of src/owner.ts, each a ProtocolError and nothing stored or
  // believed): a node's answer is data. An owner that trusted a claim without its length, a store
  // without its number, or a checkpoint or handoff of another shape would hand its caller a number
  // that no node gave.
  const answering = async (op: string, answer: () => ReturnType<typeof owner>) => {
    const ns = await cluster(1, (r) => {
      const h = head(r);
      if (h.op === "claim") return owner({ is: "claimed", epoch: h.epoch, len: 0, ckpt: null });
      return h.op === op ? answer() : undefined;
    });
    return client(ns).own("s");
  };
  test("a claim's answer that does not read is refused", async () => {
    const bad: (object | string)[] = [
      "[]",
      "5",
      {},
      { is: 5 },
      { is: "stored", seq: 1 },
      { is: "claimed", epoch: 1, ckpt: null },
      { is: "claimed", epoch: 1, len: "x", ckpt: null },
      { is: "claimed", epoch: 1, len: 0 , ckpt: "x" },
      { is: "claimed", epoch: 1, len: 0, ckpt: [1] },
    ];
    for (const a of bad) {
      const [n] = await cluster(1, () => owner(a));
      await assert.rejects(client([n]).takeover("s", 1n), ProtocolError, JSON.stringify(a));
    }
    const [k] = await cluster(1, () => ({ kind: K.Batches, body: new Uint8Array() }));
    await assert.rejects(client([k]).takeover("s", 1n), /frame kind/);
    const [w] = await cluster(1, () => owner({ is: "claimed", epoch: 1, len: 3, ckpt: 2 }));
    const o = await client([w]).takeover("s", 1n);
    assert.deepEqual([o.len, o.checkpointSeq], [3n, 2n]);
    const [z] = await cluster(1, () => owner({ is: "stored", seq: 1 }));
    await assert.rejects(client([z]).takeover("s", 1n), /unexpected stored answer to a claim/);
  });
  test("an append's, read's and control's answer that does not read is refused", async () => {
    for (const a of [{ is: "claimed" }, { is: "stored" }, { is: "stored", seq: "x" }]) {
      const o = await answering("append", () => owner(a));
      await assert.rejects(o.append([ev("x")]), ProtocolError, JSON.stringify(a));
    }
    await assert.rejects((await answering("append", () => owner({ is: "events" }))).append([ev("x")]), /unexpected events answer to an owner's append/);
    await assert.rejects((await answering("read", () => owner({ is: "stored", seq: 1 }))).read(0n), /unexpected answer to an owner's read/);
    await assert.rejects((await answering("control", () => owner({ is: "stored", seq: 1 }))).readCheckpoint(), /unexpected answer to an owner's control/);
    await assert.rejects((await answering("control", () => owner({ is: "stored", seq: 1 }))).lastHandoff(), /unexpected answer to an owner's control/);
  });
  test("a stream name of 1 to 255 bytes is claimed; another is refused before a node is asked", async () => {
    const asked: string[] = [];
    const [n] = await cluster(1, (r) => {
      asked.push(String(head(r).op));
      return owner({ is: "claimed", epoch: head(r).epoch, len: 0, ckpt: null });
    });
    const c = client([n]);
    await c.own("x");
    await c.own("é".repeat(127) + "x"); // (255 bytes)
    assert.equal(asked.length, 2);
    for (const bad of ["", "é".repeat(127) + "xx"]) await assert.rejects(c.own(bad), /1\.\.255 bytes/);
    assert.equal(asked.length, 2);
  });
  test("only a checkpoint moves the checkpoint's number; a handoff says where it is from and to", async () => {
    const bodies: string[] = [];
    const ns = await cluster(1, (r) => {
      const h = head(r);
      if (h.op === "claim") return owner({ is: "claimed", epoch: h.epoch, len: 0, ckpt: null });
      bodies.push(dec.decode(r.body));
      return owner({ is: "stored", seq: bodies.length - 1 });
    });
    const o = await client(ns).own("s");
    await o.append([ev("a")]);
    assert.equal(o.checkpointSeq, undefined);
    await o.checkpoint(1n, "{}");
    assert.equal(o.checkpointSeq, 1n);
    await o.handoff(2n, "b", "n");
    await o.append([ev("c")]);
    assert.equal(o.checkpointSeq, 1n);
    assert.match(bodies[1], /"type":"checkpoint","state":\{\}\}/);
    assert.match(bodies[2], new RegExp(`"type":"handoff","from":${o.epoch},"to":"b","note":"n"`));
  });
  test("a checkpoint and a handoff that do not read are refused, and none is none", async () => {
    const control = (fields: object) => answering("control", () => owner({ is: "control", ...fields }));
    for (const ckpt of [[1], [1, 2, 3], "x", 5, ["x", 1]]) await assert.rejects((await control({ ckpt })).readCheckpoint(), /a bad checkpoint/, JSON.stringify(ckpt));
    for (const handoff of [[1, 2, "b"], [1, 2, "b", "n", 0], [1, "x", "b", "n"], ["x", 2, "b", "n"], [1, 2, 5, "n"], [1, 2, "b", 5], "x", 5]) {
      await assert.rejects((await control({ handoff })).lastHandoff(), /a bad handoff/, JSON.stringify(handoff));
    }
    for (const f of [{}, { ckpt: null, handoff: null }]) {
      const o = await control(f);
      assert.equal(await o.readCheckpoint(), null);
      assert.equal(await o.lastHandoff(), null);
    }
  });
  test("a refusal's code says what is thrown, and its words when it has none", async () => {
    const refuse = async (code: string, fields: object = {}) => {
      const o = await answering("read", () => owner({ is: "refused", code, ...fields }));
      return o.read(0n).then(
        () => undefined,
        (e: unknown) => e,
      ) as Promise<never>;
    };
    const fenced = (await refuse("fenced", { at: 7, why: "newer" })) as RefusedError;
    assert.ok(fenced instanceof RefusedError);
    assert.deepEqual([fenced.reason, fenced.epoch, fenced.message], ["fenced", 7n, "leader0: fenced: newer"]);
    const deleted = (await refuse("deleted", { at: 3 })) as RefusedError;
    assert.deepEqual([deleted.reason, deleted.epoch, deleted.message], ["deleted", 3n, "leader0: deleted: "]);
    const malformed = (await refuse("malformed", { at: 3, why: "bad" })) as RefusedError;
    assert.deepEqual([malformed.reason, malformed.epoch], ["malformed", undefined]);
    const unknown = await refuse("unknown", { why: "lost" });
    assert.ok((unknown as object) instanceof OutcomeUnknownError);
    assert.equal((unknown as Error).message, "leader0: unknown: lost");
    const reclaim = (await refuse("reclaim", { at: 5, why: "restarted" })) as ReclaimError;
    assert.ok(reclaim instanceof ReclaimError);
    assert.deepEqual([reclaim.answer, reclaim.at, reclaim.message], ["reclaim", 5n, "leader0: reclaim: restarted"]);
    const other = (await refuse("odd", { why: 9 })) as OwnerAnswerError;
    assert.ok(other instanceof OwnerAnswerError && !(other instanceof ReclaimError) && !(other instanceof RefusedError));
    assert.deepEqual([other.answer, other.at, other.message], ["odd", 0n, "leader0: odd: "]);
    // (no code at all: an answer of no name)
    const nameless = (await refuse(undefined as never)) as OwnerAnswerError;
    assert.deepEqual([nameless.answer, nameless.message], ["", "leader0: : "]);
  });
});

describe("the error taxonomy (clients/ARCHITECTURE.md)", () => {
  test("NotSent and Timeout are kinds of Transport; Reclaim of OwnerAnswer; each with its code", async () => {
    const { TransportError, NotSentError: NS, TimeoutError: TO, ReclaimError: RC, OwnerAnswerError: OA, RefusedError: RF, Leader0Error } = await import("../src/index.ts");
    const ns = new NS("x");
    const to = new TO("x");
    assert.ok(ns instanceof TransportError && to instanceof TransportError && ns instanceof Leader0Error);
    assert.deepEqual([ns.code, to.code, new TransportError("x").code], ["L0_IO", "L0_TIMEOUT", "L0_IO"]);
    assert.ok(new RC("reclaim", 0n, "") instanceof OA);
    assert.deepEqual([new RF("x", "conflict").reason, new RF("x", "fenced", 3n).epoch], ["conflict", 3n]);
    assert.equal(ns.name, "NotSentError");
  });
});

describe("edges (what mutation testing found the suites let live)", () => {
  test("a frame split byte by byte across reads, and two frames in one read, each read whole", async () => {
    const big = new Uint8Array(70000).fill(9);
    const [n] = await cluster(1, (r) => {
      if (r.json?.op === "floor") {
        // (two answers in one write: one to a request given up on, then this one)
        const a = new TextEncoder().encode('{"op":"deleted","epoch":4}');
        const f1 = new Uint8Array(13 + 2);
        new DataView(f1.buffer).setUint32(0, 9 + 2, true);
        f1[4] = K.ControlResp;
        new DataView(f1.buffer).setBigUint64(5, 999n, true);
        const f2 = new Uint8Array(13 + a.length);
        new DataView(f2.buffer).setUint32(0, 9 + a.length, true);
        f2[4] = K.ControlResp;
        new DataView(f2.buffer).setBigUint64(5, BigInt(r.id), true);
        f2.set(a, 13);
        const both = new Uint8Array(f1.length + f2.length);
        both.set(f1);
        both.set(f2, f1.length);
        r.sock.write(both);
        return;
      }
      // a frame of 70 KB, a byte a write for its header and first bytes, then the rest
      const b = encodeBatch("s", "w", 1n, 0n, [{ timeUs: 1n, payload: big }]);
      const ans = batches(b);
      const f = new Uint8Array(13 + ans.length);
      new DataView(f.buffer).setUint32(0, 9 + ans.length, true);
      f[4] = K.Batches;
      new DataView(f.buffer).setBigUint64(5, BigInt(r.id), true);
      f.set(ans, 13);
      let at = 0;
      const step = (): void => {
        if (at >= f.length || r.sock.destroyed) return;
        const k = at < 40 ? 1 : 1 << 14;
        r.sock.write(f.subarray(at, at + k));
        at += k;
        setImmediate(step);
      };
      if (r.json?.op === "read_cursor") step();
      else if (r.json?.op === "nodes") return json({ op: "nodes", nodes: [] });
    });
    const c = client([n], { rpcTimeoutMs: 3000 });
    assert.equal(await c.deletedBelow("s"), 4n);
    const got = await c.consumerAt("s").poll(1 << 20);
    assert.equal(got[0].payload.length, 70000);
    assert.ok(got[0].payload.every((x) => x === 9));
  });

  test("a producer refuses a bad name, a key over 1024 bytes and a 65537th event; full by bytes too", async () => {
    const c = client(await cluster(1));
    assert.throws(() => c.producer("", "w"), /stream name/);
    assert.throws(() => c.producer("s", "w".repeat(256)), /writer name/);
    assert.equal(c.producer("s".repeat(255), "w".repeat(255)).stream.length, 255);
    const p = c.producer("s", "w", { codec: Codec.None });
    assert.throws(() => p.put(1n, new Uint8Array(1025), ""), /key/);
    p.put(1n, new Uint8Array(1024), "");
    assert.equal(p.nextSeq, 1n);
    assert.equal(p.isFull(), false);
    p.send(1n, "", new Uint8Array((1 << 20) - 1025));
    assert.equal(p.isFull(), false);
    p.send(1n, "", new Uint8Array(1));
    assert.equal(p.isFull(), true);
    const q = c.producer("s", "w");
    for (let i = 0; i < 65536; i++) q.send(1n, "", "");
    assert.throws(() => q.send(1n, "", ""), /65536/);
    assert.equal(q.nextSeq, 65536n);
    assert.equal(q.codec, Codec.Zstd);
  });

  test("a producer's copies are the nodes', two of three; its home the node that answered, whatever its writer", async () => {
    const ns = await cluster(3);
    const c = client(ns);
    for (const n of ns) {
      n.handler = (r) =>
        r.kind === K.Control ? json({ op: "nodes", nodes: ns.map((m, i) => ({ id: i, domain: "", addr: m === n ? "" : m.addr })) }) : { kind: K.Ack, body: ack(0) };
    }
    // (no writer spread by a hash: each writer's batches all on the node that answered)
    const homes = new Set<number>();
    for (let k = 0; k < 12; k++) {
      const p = c.producer("s", `w${k}`, { codec: Codec.None });
      for (let b = 0; b < 2; b++) {
        p.send(1n, "", "x");
        await p.flush();
      }
      await p.sync();
      const at = ns.map((n) => n.of(K.Append).filter((r) => batchOf(r).writer === `w${k}`));
      const home = at.findIndex((a) => a.length > 0);
      assert.equal(at[home].length, 2, `w${k}: both batches on one node`);
      assert.equal(at[home][0].body[0], 2);
      homes.add(home);
    }
    assert.deepEqual([...homes], [0], "every writer at the node that answered");
    // three nodes, none by a name this client has: two copies, though it was given one address (a
    // batch on one node alone is one a reader caught up by the two others never gets)
    let asks = 0;
    const one = await cluster(1, (r) => {
      if (r.kind !== K.Control) return { kind: K.Ack, body: ack(0) };
      if (++asks > 1) return { kind: K.Error, body: enc.encode("it has heard no peer") };
      return json({ op: "nodes", nodes: [0, 1, 2].map((id) => ({ id, domain: "", addr: `tcp://in:${id}` })) });
    });
    const q = client(one).producer("s", "w", { codec: Codec.None });
    // (asked once, at its first append: what a node said stands)
    for (let b = 0; b < 2; b++) {
      q.send(1n, "", "x");
      await q.flush();
      await q.sync();
    }
    assert.deepEqual(one[0].of(K.Append).map((r) => r.body[0]), [2, 2]);
    // a stream of one node: one copy asked
    const two = await cluster(2, (r) => (r.kind === K.Control ? json({ op: "nodes", nodes: [{ id: 0, domain: "", addr: "" }] }) : { kind: K.Ack, body: ack(0) }));
    const p = client(two).producer("t", "w", { codec: Codec.None });
    p.send(1n, "", "x");
    await p.flush();
    await p.sync();
    assert.equal(two.flatMap((n) => n.of(K.Append))[0].body[0], 1); // (the client's default would be 2)
  });

  test("a consumer refuses a bad name and a cursor over 4096 logs, and reads on past a batch that holds nothing for it", async () => {
    let calls = 0;
    const b0 = encodeBatch("s", "w", 1n, 0n, [ev("old")]);
    const b1 = encodeBatch("s", "w", 1n, 1n, [ev("new")]);
    const ns = await cluster(1, (r) => {
      if (r.json?.op === "nodes") return json({ op: "nodes", nodes: [] });
      calls++;
      const cur = r.json?.cursor as [string, number, number][];
      // (first a batch the cursor is past, then the next)
      return { kind: K.Batches, body: cur.length === 0 || cur[0][2] === 0 ? batches(b0) : cur[0][2] === 1 ? batches(b1) : batches() };
    });
    const c = client(ns);
    assert.throws(() => c.consumerAt(""), /stream name/);
    const r = c.consumerAt("s", new Cursor().set("w", 1n, 1n));
    const got = await r.poll();
    assert.deepEqual(got.map((e) => dec.decode(e.payload)), ["new"]);
    assert.equal(calls, 1);
    const wide = new Cursor();
    for (let i = 0; i < 4097; i++) wide.set(`w${i}`, 1n, 0n);
    await assert.rejects(c.consumerAt("s", wide).poll(), /4097 writer logs/);
  });
});
