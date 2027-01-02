// The TypeScript client end to end against real leader0-node processes on loopback: every
// scenario of clients/conformance/scenarios.json, each a test whose title starts with its id (the
// last test checks none is missing). What an application sees across a node killed or stalled
// mid-request, a tail's node restarted, a token refused, replicas' duplicates, large events, an
// owned stream taken over, and a cluster over TLS. Over TCP, the native protocol: no HTTP door.
//
// Needs leader0-node (tests/cluster.ts says where it looks); without one the scenarios are
// skipped, saying so. On the Community node, which runs alone, those of several nodes are skipped.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { after, before, describe, test } from "node:test";

import {
  type Client,
  Codec,
  InvalidArgumentError,
  NotSentError,
  OutcomeUnknownError,
  ReclaimError,
  type Producer,
  RefusedError,
  Start,
  StillInFlightError,
  TimeoutError,
} from "../src/index.ts";
import { epochNow } from "../src/clock.ts";
import { Cluster, nodeBin } from "./cluster.ts";

const bin = nodeBin();

/** clients/conformance/scenarios.json: the acceptance behaviours every client enumerates. */
const scenarios = new Map(
  (
    JSON.parse(readFileSync(new URL("../../conformance/scenarios.json", import.meta.url), "utf8")) as {
      scenarios: { id: string; title: string }[];
    }
  ).scenarios.map((x) => [x.id, x.title]),
);
const enumerated = new Set<string>();

/** A test of scenario `id`, its title the scenario's. */
type Fn = (t: any) => void | Promise<void>;
function scenario(id: string, opts: { skip?: boolean | string }, fn: Fn): void {
  const title = scenarios.get(id);
  if (!title) throw new Error(`no scenario ${id} in clients/conformance/scenarios.json`);
  enumerated.add(id);
  test(`${id}: ${title}`, opts, fn);
}
const dec = new TextDecoder();
const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

/** Every event of the stream from the start, till caught up: their payloads. */
async function drain(c: Client, stream: string): Promise<string[]> {
  const r = await c.consumer(stream, null, Start.beginning());
  const out: string[] = [];
  for (let tries = 0; ; ) {
    let ev;
    try {
      ev = await r.poll(1 << 20);
    } catch (e) {
      if (++tries > 100) throw e;
      await sleep(50);
      continue;
    }
    if (ev.length === 0) return out;
    for (const e of ev) out.push(dec.decode(e.payload));
  }
}

const numbered = (from: number, to: number): string[] => Array.from({ length: to - from }, (_, i) => `e${from + i}`);

function sendNumbered(p: Producer, from: number, to: number): void {
  for (let i = from; i < to; i++) p.send(BigInt(i), `e${i}`, `e${i}`);
}

async function flushSync(p: Producer): Promise<void> {
  await p.flush();
  await p.sync();
}

describe("acceptance against leader0-node", { skip: bin ? false : "no leader0-node (set LEADER0_NODE, or cargo build --release --bin leader0-node)" }, () => {
  let c: Cluster;
  let three = true;
  const clients: Client[] = [];
  const client = (...a: Parameters<Cluster["client"]>): Client => {
    const x = c.client(...a);
    clients.push(x);
    return x;
  };

  before(async () => {
    const got = await Cluster.init(bin!, 3);
    if (!got) {
      three = false;
      process.stderr.write("the Community node runs alone: the scenarios of several nodes are skipped\n");
    }
    c = got ?? (await Cluster.init(bin!, 1))!;
    await c.startAll();
  });

  after(async () => {
    for (const x of clients) x.close();
    await c?.destroy();
  });

  scenario("C01", {}, async () => {
    const cl = client();
    const p = cl.producer("ts.trades", "feed-a");
    sendNumbered(p, 0, 50);
    await flushSync(p);
    sendNumbered(p, 50, 100);
    await flushSync(p);
    assert.equal(p.nextSeq, 100n);
    assert.deepEqual(await drain(cl, "ts.trades"), numbered(0, 100));
  });

  scenario("C02", {}, async () => {
    const cl = client();
    let r = await cl.consumer("ts.trades", "g", Start.committed(Start.beginning()));
    let read = 0;
    while (read < 30) {
      const ev = await r.poll(200);
      if (!ev.length) break;
      read += ev.length;
    }
    assert.ok(read > 0 && read < 100, `read ${read}`);
    await r.commit();
    const other = client();
    r = await other.consumer("ts.trades", "g", Start.committed(Start.beginning()));
    let rest = 0;
    for (let ev = await r.poll(); ev.length; ev = await r.poll()) rest += ev.length;
    assert.equal(read + rest, 100);
    assert.equal((await other.position("ts.trades", "g"))?.size, 1);
  });

  scenario("C03", {}, async () => {
    const r = await client().consumer("ts.trades", "h", Start.end());
    assert.deepEqual(await r.poll(), []);
  });

  scenario("C04", { skip: "a cell has no compacted streams yet" }, async () => {
    const cl = client();
    const s = cl.producer("state", "w");
    s.put(1n, "k1", "old");
    s.put(2n, "k2", "v2");
    s.put(3n, "k1", "new");
    await flushSync(s);
    const e = await cl.latest("state");
    assert.deepEqual(
      e.map((x) => [dec.decode(x.key), dec.decode(x.value)]),
      [
        ["k1", "new"],
        ["k2", "v2"],
      ],
    );
  });

  scenario("C05", {}, async () => {
    const cl = client();
    assert.deepEqual(await cl.streams("ts.t"), ["ts.trades"]);
    const below = await cl.delete("ts.trades");
    assert.ok(below > 0n);
    assert.equal(await cl.deletedBelow("ts.trades"), below);
    assert.deepEqual(await drain(cl, "ts.trades"), []);
  });

  scenario("C06", {}, async () => {
    const cl = client();
    const big = new Uint8Array(900 << 10).map((_, i) => (i * 7 + Math.floor(i / 251)) & 0xff);
    await cl.append("ts.big", "w", 1n, 0n, [{ timeUs: 1n, payload: big }]);
    const r = await cl.consumer("ts.big", null, Start.beginning());
    const got = await r.poll(1 << 20);
    assert.equal(got.length, 1);
    assert.deepEqual(got[0].payload, big);
    await assert.rejects(cl.append("ts.big", "w", 1n, 1n, [{ timeUs: 1n, payload: new Uint8Array(9 << 20) }]), InvalidArgumentError);
  });

  scenario("C07", {}, async () => {
    const cl = client();
    for (const [i, codec] of [Codec.Zstd, Codec.Lz4, Codec.None].entries()) {
      const p = cl.producer(`ts.many.${i}`, "w", { codec });
      sendNumbered(p, 0, 1000);
      await flushSync(p);
      assert.deepEqual(await drain(cl, `ts.many.${i}`), numbered(0, 1000));
    }
  });

  scenario("C08", {}, async () => {
    const cl = client({ rpcTimeoutMs: 500, appendDeadlineMs: 1500 }, "not-the-token");
    const e = await cl.append("ts.auth", "w", 1n, 0n, [{ timeUs: 1n, payload: "x" }]).catch((x: unknown) => x);
    assert.ok(e instanceof NotSentError, String(e));
    assert.match(e.message, /token|refused/);
    assert.deepEqual(await drain(client(), "ts.auth"), []);
  });

  scenario("C22", {}, async () => {
    const cl = client({ rpcTimeoutMs: 500, appendDeadlineMs: 1500 }, "not-the-token");
    const p = cl.producer("ts.auth-p", "w");
    sendNumbered(p, 0, 1);
    await p.flush();
    const e = await p.sync().catch((x: unknown) => x);
    assert.ok(e instanceof StillInFlightError, String(e));
    assert.match(e.message, /token|refused/);
    assert.deepEqual(await drain(client(), "ts.auth-p"), []);
  });

  scenario("C09", {}, async () => {
    const cl = client();
    const a = cl.producer("ts.dedup", "replica-a");
    const b = cl.producer("ts.dedup", "replica-b");
    sendNumbered(a, 0, 20);
    sendNumbered(b, 0, 20);
    await flushSync(a);
    await flushSync(b);
    const ev = [{ timeUs: 1n, key: "x-1", payload: "x" }];
    await cl.append("ts.dedup", "retry", 7n, 0n, ev);
    await cl.append("ts.dedup", "retry", 7n, 0n, ev);
    await assert.rejects(cl.append("ts.dedup", "retry", 7n, 0n, [{ timeUs: 1n, key: "x-2", payload: "y" }]), RefusedError);
    const got = await drain(cl, "ts.dedup");
    for (const e of numbered(0, 20)) assert.equal(got.filter((x) => x === e).length, 1, `${e} in ${got}`);
    assert.equal(got.filter((x) => x === "x").length, 1);
    assert.equal(got.length, 21);
  });

  test("an owner whose clock ran ahead fenced the nodes: the next claim goes past the fence", async () => {
    // Why: Client.own claims at its clock; an owner an hour ahead fenced the nodes past it, and
    // the claim is refused Fenced(f) with f above it. It claims again once at f+1 (the
    // OwnedClockAhead model, past_fence), a takeover whatever the clocks say.
    const cl = client();
    const ahead = await cl.takeover("ts.owned.ahead", epochNow() + 3_600_000_000_000n);
    const o = await cl.own("ts.owned.ahead");
    assert.equal(o.epoch, ahead.epoch + 1n);
    await assert.rejects(ahead.append([{ timeUs: 1n, payload: "late" }]), (e: unknown) => e instanceof RefusedError && e.reason === "fenced" && e.epoch === o.epoch);
  });

  scenario("C10", {}, async () => {
    const cl = client();
    const a = await cl.own("ts.owned");
    assert.equal(a.len, 0n);
    const ev = (p: string, t: bigint) => ({ timeUs: t, payload: p });
    assert.equal(await a.append([ev("a0", 1n), ev("a1", 2n), ev("a2", 3n)]), 0n);
    assert.equal(a.len, 3n);
    assert.equal(await a.checkpoint(4n, '{"pos":3}'), 3n);
    assert.equal(await a.handoff(5n, "owner-b", "rolling"), 4n);
    await a.told();
    const b = await client().own("ts.owned");
    assert.ok(b.epoch > a.epoch);
    assert.equal(b.len, 5n);
    assert.equal(b.checkpointSeq, 3n);
    const ck = await b.readCheckpoint();
    assert.equal(ck?.seq, 3n);
    assert.match(ck!.state, /"pos":3/);
    assert.deepEqual(await b.lastHandoff(), { seq: 4n, from: a.epoch, to: "owner-b", note: "rolling" });
    await assert.rejects(a.append([ev("late", 6n)]), (e: unknown) => e instanceof RefusedError && e.reason === "fenced" && e.epoch === b.epoch);
    assert.equal(await b.append([ev("b0", 6n)]), 5n);
    const read = await b.read(0n, 1 << 20);
    assert.deepEqual(read.slice(0, 3).map((e) => [e.seq, dec.decode(e.payload)]), [
      [0n, "a0"],
      [1n, "a1"],
      [2n, "a2"],
    ]);
  });

  scenario("C21", {}, async () => {
    // A producer whose clock ran ahead by an hour wrote first; one on the right clock is fenced
    // by the node (ack Rejected) and goes on past the epoch ahead, not an hour later (R18).
    const cl = client();
    const ahead = BigInt(Date.now()) * 1_000_000n + 3_600_000_000_000n;
    const first = cl.producer("ts.ahead", "w", { epoch: ahead });
    first.send(1n, "", "ahead");
    await flushSync(first);
    const p = cl.producer("ts.ahead", "w");
    assert.ok(p.epoch < ahead);
    p.send(2n, "", "refused");
    const e = await flushSync(p).catch((x: unknown) => x);
    assert.ok(e instanceof RefusedError && e.reason === "rejected", String(e));
    assert.ok(p.epoch > ahead, `${p.epoch} not above ${ahead}`);
    assert.equal(p.nextSeq, 0n);
    p.send(3n, "", "behind");
    await flushSync(p);
    assert.deepEqual(await drain(cl, "ts.ahead"), ["ahead", "behind"]);
  });

  scenario("C11", { skip: !three }, async () => {
    const cl = client();
    const p = cl.producer("ts.kill", "w");
    sendNumbered(p, 0, 10);
    await flushSync(p);
    const pref = cl.first();
    await c.kill(pref);
    sendNumbered(p, 10, 20);
    await flushSync(p);
    assert.deepEqual(await drain(cl, "ts.kill"), numbered(0, 20));
    await c.start(pref);
    assert.deepEqual(await drain(cl, "ts.kill"), numbered(0, 20));
  });

  scenario("C12", { skip: !three }, async () => {
    const cl = client();
    const p = cl.producer("ts.window", "w", { codec: Codec.None });
    const pref = cl.first();
    for (let i = 0; i < 200; i++) {
      sendNumbered(p, i, i + 1);
      await p.flush();
      if (i === 100) await c.kill(pref);
    }
    await p.sync();
    assert.equal(p.inFlight, 0);
    assert.deepEqual(await drain(cl, "ts.window"), numbered(0, 200));
    await c.start(pref);
  });

  scenario("C13", { skip: !three }, async () => {
    const pref = 0;
    // (a client of that node alone: no other to fail over to)
    const cl = client({ rpcTimeoutMs: 300, appendDeadlineMs: 1200 }, c.token, [c.dialAddrs[pref]]);
    const p = cl.producer("ts.stall", "w", { codec: Codec.None });
    sendNumbered(p, 0, 5);
    await flushSync(p);
    // (every node: a cell tells a client of its leader, where the batch would settle)
    for (let i = 0; i < c.n; i++) await c.stop(i);
    try {
      sendNumbered(p, 5, 10);
      await p.flush();
      const e = await p.sync().catch((x: unknown) => x);
      assert.ok(e instanceof StillInFlightError && e.mayBeStored && e.code === "L0_OUTCOME_UNKNOWN", String(e));
      assert.equal(p.inFlight, 1);
    } finally {
      for (let i = 0; i < c.n; i++) c.cont(i);
    }
    await p.sync(); // (its very bytes again: a duplicate if the node had stored them)
    assert.equal(p.inFlight, 0);
    assert.deepEqual(await drain(client(), "ts.stall"), numbered(0, 10));
  });

  scenario("C14", { skip: !three }, async () => {
    const all = client();
    await all.append("ts.del", "w", 1n, 0n, [{ timeUs: 1n, payload: "x" }]);
    // (its connection to the node its requests go to first open, so the delete is sent; the floor
    // before it is asked of the next node, which runs)
    const cl = client({ rpcTimeoutMs: 400 });
    assert.equal(await cl.deletedBelow("ts.del"), 0n);
    const pref = cl.first();
    await c.stop(pref);
    try {
      await assert.rejects(cl.delete("ts.del"), OutcomeUnknownError);
    } finally {
      c.cont(pref);
    }
    let below = 0n;
    for (let k = 0; k < 100 && below === 0n; k++) {
      below = await all.deletedBelow("ts.del").catch(() => 0n);
      if (below === 0n) await sleep(50);
    }
    assert.ok(below > 0n, "the delete the stalled node took applied once it ran again");
  });

  scenario("C15", { skip: !three }, async () => {
    const cl = client();
    await cl.append("ts.del2", "w", 1n, 0n, [{ timeUs: 1n, payload: "x" }]);
    const pref = cl.first();
    await c.kill(pref);
    try {
      const below = await cl.delete("ts.del2");
      assert.ok(below > 0n);
      assert.deepEqual(await drain(cl, "ts.del2"), []);
    } finally {
      await c.start(pref);
    }
  });

  scenario("C16", { skip: !three }, async () => {
    const all = client();
    const pref = all.first();
    // (above the node's own timeout: an owner's append waits for every node's answer)
    const cl = client({ rpcTimeoutMs: 2000 }, c.token, [c.dialAddrs[pref]]);
    const o = await cl.own("ts.own.stall");
    assert.equal(await o.append([{ timeUs: 1n, payload: "a" }]), 0n);
    await c.stop(pref);
    try {
      await assert.rejects(o.append([{ timeUs: 2n, payload: "b" }]), OutcomeUnknownError);
    } finally {
      c.cont(pref);
    }
    await assert.rejects(o.append([{ timeUs: 3n, payload: "c" }]), (e: unknown) => e instanceof OutcomeUnknownError && /earlier/.test(e.message));
    // taken over again: what was stored is read, numbered on densely
    const n = await all.own("ts.own.stall");
    assert.ok(n.len === 1n || n.len === 2n, `len ${n.len}`);
    const read = await n.read(0n);
    assert.deepEqual(read.map((e) => dec.decode(e.payload)), n.len === 2n ? ["a", "b"] : ["a"]);
  });

  // every claim waits `rpc_timeout_ms` for its peers' promises, and a busy runner stalls a node
  // for hundreds of ms: at 300 ms such a claim was answered "unknown". Peers stopped for 0.35 s:
  // a new stream's claim (every node) with one stopped, then a later one (a majority) with both
  test("a claim waits out peers that stall for a moment", { skip: !three }, async () => {
    const cl = client();
    const pref = cl.first();
    for (const after of [[1], [1, 2]]) {
      const peers = after.map((k) => (pref + k) % 3);
      for (const p of peers) await c.stop(p);
      const claim = cl.own("ts.claim.stall");
      claim.catch(() => {}); // (awaited below, after the peers run again)
      try {
        await sleep(350);
      } finally {
        for (const p of peers) c.cont(p);
      }
      await (await claim).append([{ timeUs: 1n, payload: "e" }]);
    }
  });

  // Why: a client sends every request to one node, and to another only in place of one that
  // failed (no stream is routed by a hash of its name any more): a write acknowledged through any
  // node of a cell is what a read through any other sees. Events, a commit and a delete, each
  // through node w alone; read through a client whose requests go to node r first: every event,
  // and a poll empty only past them; the end past them; the position last committed; the floor the
  // delete's.
  test("a write through any node is read through every node", { skip: !three }, async () => {
    const through = (i: number) => client({}, c.token, [c.dialAddrs[i]]);
    // (a read is caught up only where two of the three nodes say so: R11)
    const from = (i: number) => client({}, c.token, [...c.dialAddrs.slice(i), ...c.dialAddrs.slice(0, i)]);
    const written: string[] = [];
    for (let w = 0; w < c.n; w++) {
      const writer = through(w);
      const p = writer.producer("ts.any", `w${w}`);
      for (let i = 0; i < 3; i++) {
        p.send(BigInt(i), `e${w}-${i}`, `e${w}-${i}`);
        written.push(`e${w}-${i}`);
      }
      await flushSync(p);
      const at = await from(w).consumer("ts.any", "g", Start.beginning());
      while ((await at.poll()).length) {}
      await at.commit();
      for (let r = 0; r < c.n; r++) {
        const reader = from(r);
        const got = [];
        const cr = await reader.consumer("ts.any", null, Start.beginning());
        for (let ev = await cr.poll(); ev.length; ev = await cr.poll()) got.push(...ev.map((e) => dec.decode(e.payload)));
        assert.deepEqual(got.sort(), [...written].sort(), `written through ${w}, read through ${r}`);
        const end = await reader.consumer("ts.any", null, Start.end());
        assert.deepEqual(end.cursor.toJSON().sort(), cr.cursor.toJSON().sort(), `the end, through ${r}`);
        assert.deepEqual((await reader.position("ts.any", "g"))?.toJSON().sort(), at.cursor.toJSON().sort(), `the position, through ${r}`);
        assert.equal(reader.first(), 0, `read through ${r}`);
      }
    }
    for (let w = 0; w < c.n; w++) {
      const s = `ts.gone.${w}`;
      const writer = through(w);
      await writer.append(s, "w", 1n, 0n, [{ timeUs: 1n, payload: "x" }]);
      const below = await writer.delete(s);
      assert.ok(below > 0n);
      for (let r = 0; r < c.n; r++) assert.equal(await through(r).deletedBelow(s), below, `deleted through ${w}, asked through ${r}`);
    }
  });

  scenario("C17", { skip: !three }, async () => {
    const cl = client();
    const o = await cl.own("ts.own.kill");
    await o.append([{ timeUs: 1n, payload: "a" }]);
    const pref = cl.first();
    await c.kill(pref);
    await sleep(200); // (the close seen: an append written in the instant of the kill may have reached it)
    try {
      // (a cell's next node holds the claim and stores it; one of releases up to 0.10 does not)
      let stored = 1n;
      try {
        assert.equal(await o.append([{ timeUs: 2n, payload: "b" }]), 1n);
        stored = 2n;
      } catch (e) {
        if (!(e instanceof ReclaimError || (e instanceof RefusedError && e.reason === "fenced"))) throw e;
      }
      const again = await cl.own("ts.own.kill");
      assert.equal(again.len, stored);
      assert.equal(await again.append([{ timeUs: 3n, payload: "c" }]), stored);
    } finally {
      await c.start(pref);
    }
  });

  scenario("C18", { skip: !three }, async () => {
    const cl = client();
    const pc = client();
    const p = pc.producer("ts.tail", "w");
    let t = await cl.tail("ts.tail");
    await assert.rejects(t.next(100), TimeoutError);
    sendNumbered(p, 0, 5);
    await flushSync(p);
    let seen = 0;
    while (seen < 5) seen += (await t.next(5000)).length;
    const pref = cl.first();
    await c.kill(pref);
    let ended: unknown;
    for (;;) {
      try {
        await t.next(5000);
      } catch (e) {
        ended = e;
        break;
      }
    }
    assert.ok(!(ended instanceof TimeoutError), String(ended));
    const at = t.cursor;
    t.close();
    sendNumbered(p, 5, 10);
    await flushSync(p);
    t = await cl.tail("ts.tail", at);
    const got: string[] = [];
    while (got.length < 5) for (const e of await t.next(5000)) got.push(dec.decode(e.payload));
    assert.deepEqual(got, numbered(5, 10));
    t.close();
    await c.start(pref);
    t = await cl.tail("ts.tail");
    seen = 0;
    while (seen < 10) seen += (await t.next(5000)).length;
    assert.equal(seen, 10);
    t.close();
  });

  scenario("C19", { skip: !three }, async () => {
    const cl = client();
    const pc = client();
    const [a, b] = ["ts.set.0", "ts.set.1"];
    const waitAdded = async (f: Awaited<ReturnType<Client["follow"]>>, n: number) => {
      let added = 0;
      while (added < n) {
        const x = await f.next(5000);
        if ("changed" in x) added += x.changed.added.length;
      }
    };
    let f = await cl.follow([a, b]);
    await waitAdded(f, 2);
    for (const s of [a, b]) await pc.append(s, "w", 1n, 0n, [{ timeUs: 1n, payload: "x" }]);
    let seen = 0;
    while (seen < 2) {
      const x = await f.next(5000);
      if ("events" in x) seen += x.events.length;
    }
    const members = f.members();
    assert.deepEqual(members, [a, b].sort());
    const node = cl.first(); // (the follow's node: the one that answered the client last)
    await c.kill(node);
    let ended: unknown;
    for (;;) {
      try {
        await f.next(5000);
      } catch (e) {
        ended = e;
        break;
      }
    }
    assert.ok(!(ended instanceof TimeoutError), String(ended));
    f.close();
    // (a cell that lost its leader refuses for an election, and one whose other node only just
    // restarted for 10 s more: asked again)
    for (const until = Date.now() + 30_000; ; ) {
      try {
        f = await cl.follow(members);
        await waitAdded(f, 2);
        break;
      } catch (e) {
        if (Date.now() > until) throw e;
        await sleep(100);
      }
    }
    await pc.append(a, "w", 1n, 1n, [{ timeUs: 2n, payload: "y" }]);
    let got: string | undefined;
    while (!got) {
      const x = await f.next(5000);
      if ("events" in x && x.events.length) got = dec.decode(x.events[0].payload);
    }
    assert.equal(got, "y");
    f.close();
    await c.start(node);
  });
});

describe("acceptance over TLS", { skip: bin ? false : "no leader0-node" }, () => {
  scenario("C20", {}, async (t: { skip: (why: string) => void }) => {
    const c = (await Cluster.init(bin!, 3)) ?? (await Cluster.init(bin!, 1))!;
    try {
      if (!c.makeCerts()) {
        t.skip("no openssl to make certificates");
        return;
      }
      c.tls = true;
      await c.startAll();
      const cl = c.client();
      const p = cl.producer("ts.tls", "w");
      sendNumbered(p, 0, 10);
      await flushSync(p);
      assert.deepEqual(await drain(cl, "ts.tls"), numbered(0, 10));
      cl.close();
      // the system's CAs do not sign the node's: refused, saying why
      const bad = c.client({ ca: undefined }, c.token, [c.dialAddrs[0]]);
      const e = await bad.deletedBelow("ts.tls").catch((x: unknown) => x);
      assert.ok(e instanceof NotSentError && /TLS/.test(e.message), String(e));
      bad.close();
    } finally {
      await c.destroy();
    }
  });
});

test("every scenario of clients/conformance/scenarios.json is enumerated", () => {
  assert.deepEqual([...scenarios.keys()].filter((id) => !enumerated.has(id)), []);
});
