// A producer's appends move off a node that stops answering, to the leader that another node names
// (clients/ARCHITECTURE.md, R21; the Follow model, crates/models/src/follow.rs).
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";
import { Worker } from "node:worker_threads";

import { appendBody, newTries } from "../src/client.ts";
import { ANSWERS, Asking, Following, LATE, LEADERLESS, type Said, Stores } from "../src/follow.ts";
import { Client, ClosedError, Codec, OutcomeUnknownError, type Producer, RefusedError, RemoteError, StillInFlightError, TimeoutError, encodeBatch } from "../src/index.ts";
import { parseJson } from "../src/json.ts";
import { Owner } from "../src/owner.ts";
import { K, ctlStream, encodeFrame } from "../src/wire.ts";
import { ack } from "./fake.ts";
import { clientsDir } from "./helpers.ts";
import { type Node, type Nodes, clocked, on, sleep } from "./nodes.ts";

const EV = [{ timeUs: 1n, payload: "x" }];
const said = (leader: number | null, term: number): Said => ({ leader: leader ?? undefined, term: BigInt(term) });
const range = (n: number, from = 0) => Array.from({ length: n }, (_, i) => from + i);
const seqs = (writer: string, ...of: number[]) => of.map((s) => `${writer} ${s}`);
const append = (writer: string, seq = 0) => appendBody(1, encodeBatch("s0", writer, 1n, BigInt(seq), EV));
const nodesOf = (c: Client, i: number, stream = "s0") => c.ask(i, ctlStream("nodes", stream));
const within = (ms: number, least: number, most: number) => assert.ok(ms >= least - 0.01 && ms <= most, `${ms} ms, not ${least} to ${most}`);

/** The same numbers each run (mulberry32): below n. */
function rng(seed: number): (n: number) => number {
  return (n) => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return Math.floor((((t ^ (t >>> 14)) >>> 0) / 2 ** 32) * n);
  };
}

/** When (ms from its flush) the oldest batch that `p`'s home waits for is told its outcome. */
function toldAt(k: Nodes, p: Producer, batch: string): Promise<number> {
  const [o] = p.home.out;
  return o.told.then(() => performance.now() - k.flushed.get(batch)!);
}

/** A producer whose first batch is stored: its home is where stream `s` begins. */
async function started(k: Nodes, c: Client, stream = "s0", writer = "w0"): Promise<Producer> {
  const p = c.producer(stream, writer, { codec: Codec.None });
  await k.put(p);
  await p.sync();
  return p;
}

// ---- whom to ask, and where to go ----

// Why: which moves are safe is the model's to say, and every SDK takes the same steps.
test("model: asking takes the steps every SDK takes", () => {
  interface Step { at: number; ask?: number; said?: [number, number, (number | null)?, number?]; to?: number | null }
  const { runs } = JSON.parse(readFileSync(new URL("conformance/follow.json", clientsDir), "utf8")) as { runs: { name: string; nodes: number; home: number; since: number; steps: Step[] }[] };
  assert.ok(runs.length > 0);
  for (const r of runs) {
    const a = new Asking(r.home);
    for (const s of r.steps) {
      const name = `${r.name}: ${JSON.stringify(s)}`;
      if (s.ask !== undefined) assert.equal(a.ask(s.at, r.nodes), s.ask, name);
      if (s.said) a.said(s.said[0], s.said[1], s.at, s.said.length > 2 ? said(s.said[2]!, s.said[3]!) : undefined);
      if (s.to !== undefined) assert.equal(a.to(s.at, r.since) ?? null, s.to, name);
    }
  }
});

// Why: an append another node took was not stored by the home: counted so, appends that other nodes took never waited LATE, and a frozen home was never left. Every SDK takes these runs.
test("model: stores count the home's own as every SDK does", () => {
  interface Step { at: number; stored?: [number, "home" | "other"]; does?: "begins" | "moves"; waits?: number | null; from?: number | null }
  const { late } = JSON.parse(readFileSync(new URL("conformance/follow.json", clientsDir), "utf8")) as { late: { name: string; steps: Step[] }[] };
  assert.ok(late.length > 0);
  for (const r of late) {
    const st = new Stores();
    for (const s of r.steps) {
      if (s.stored) st.stored(s.stored[1] === "home", s.stored[0], s.at);
      if (s.does === "begins") st.begins(s.at);
      else if (s.does === "moves") st.moved();
      else assert.equal(s.does, undefined);
      if (s.waits !== undefined) assert.equal(st.since(s.waits ?? undefined) ?? null, s.from, `${r.name}: ${JSON.stringify(s)}`);
    }
  }
});

// Why (R21, rule 6): a home that stored one of its own appends since it became the home stays when an answer that names a leader lists another first; any other gives way. A home that fails is left all the same, and the next starts with none of its own stored. The runs every SDK takes (`first`).
on(3, "model: a listed node takes a home that stored none of its own, as every SDK does", async (k) => {
  interface Step { stored?: "home" | "other"; fails?: boolean; listed?: number; to?: number }
  const { first } = JSON.parse(readFileSync(new URL("conformance/follow.json", clientsDir), "utf8")) as { first: { name: string; nodes: number; home: number; steps: Step[] }[] };
  assert.ok(first.length > 0);
  const c = await k.client();
  for (const [i, r] of first.entries()) {
    const h = (await started(k, c, "s0", `w${i}`)).home;
    h.begin(r.home);
    for (const s of r.steps) {
      const now = performance.now();
      if (s.stored) h.took(s.stored === "home", now, now);
      if (s.fails) h.next();
      const at = s.listed === undefined ? h.at : h.listed(s.listed);
      if (s.to !== undefined) assert.equal(at, s.to, r.name);
    }
  }
});

// Why: for any answers in any order, it goes where the rules say, over all that was said.
test("props: asking decides as the rules read", () => {
  const r = rng(21);
  let moves = 0;
  for (let run = 0; run < 3000; run++) {
    const n = 2 + r(3);
    const home = r(n);
    const since = r(150);
    const a = new Asking(home);
    const asks: number[] = [];
    const heard: { i: number; asked: number; at: number; said: Said | undefined }[] = [];
    let at = 0;
    for (let step = 1 + r(40); step > 0; step--) {
      at += r(30);
      const back = r(3);
      if (r(2)) {
        assert.equal(a.ask(at, n), (home + 1 + (asks.length % (n - 1))) % n); // (the others in turn)
        asks.push(at);
      } else if (asks.length > back) {
        const h = { i: r(n), asked: asks.at(-1 - back)!, at, said: r(3) ? said(r(4) ? r(n) : null, r(4)) : undefined };
        heard.push(h);
        a.said(h.i, h.asked, h.at, h.said);
      }
      const named = heard.filter((h) => h.i !== home && h.at >= since && h.said?.leader !== undefined).at(-1)?.said;
      const last = heard.filter((h) => h.i === home).at(-1);
      const its = last && last.at >= since ? last.said : undefined;
      const asked = asks.at(-1);
      const inTime = heard.some((h) => h.i === home && h.asked === asked && h.at <= asked! + 25);
      const silent = asked !== undefined && asked >= since && at >= asked + 25 && !inTime;
      const worse = named && its && (its.leader === undefined || its.term < named.term);
      const want = named && named.leader !== home && (silent || worse) ? named.leader : undefined;
      assert.equal(a.to(at, since), want);
      if (want !== undefined) moves++;
    }
  }
  assert.ok(moves > 500);
});

// ---- a producer at nodes that fail ----

// Why: a frozen home must cost a fraction of the timeout, and a move that sent a producer's batches
// out of order, or let a later one pass them (here while the leader is dialled), has nodes refuse them.
on(3, "model: everything a frozen home left moves in its order, and later appends follow", async (k, ns) => {
  const c = await k.client({ to: [0, 1] });
  const p = await started(k, c);
  ns[0].frozen = true;
  ns[2].hello = 30;
  k.elect(2, 2, 1, 2);
  for (let i = 0; i < 60; i++) {
    await k.put(p);
    await sleep(2);
  }
  await p.sync();
  const took = range(60, 1).map((s) => k.took(`w0 ${s}`));
  within(took[0], LATE + ANSWERS, 110);
  within(Math.max(...took), 0, 110);
  within(Math.max(...took.slice(-6)), 0, 1); // (one flushed after the move waits for nothing)
  assert.deepEqual([ns[1].sent, ns[2].sent], [[], seqs("w0", ...range(60, 1))]);
  assert.equal(p.home.at, 2);
});

// Why: a killed node closes its connections, and the next in turn takes the appends at once, whoever
// leads; with every node down the client does not dial in a loop, and finds one that is back soon.
on(3, "model: a home that closes or refuses is left at once for the next in turn", async (k, ns) => {
  const p = await started(k, await k.client());
  ns[0].slow = 60_000;
  let one = await k.put(p);
  await sleep(10);
  await ns[0].kill();
  within(await k.told(p, one), 10, 20);
  assert.equal(p.home.at, 1);
  // (one that closes while nothing waits there is left too, though it is back by the next append)
  await ns[1].kill();
  await ns[1].listen();
  await sleep(10);
  within(await k.told(p, await k.put(p)), 0, 1);
  assert.equal(p.home.at, 2);
  await ns[0].listen();
  ns[0].slow = 0;
  await ns[2].kill(); // (the third to fail, but not in a row: there is nothing to wait for)
  await ns[2].listen();
  await sleep(10);
  within(await k.told(p, await k.put(p)), 0, 1);
  assert.equal(p.home.at, 0);
  await Promise.all(ns.map((x) => x.kill()));
  await sleep(10);
  const before = p.home.count;
  one = await k.put(p);
  await sleep(1000);
  within(p.home.count - before, 4, 40);
  await ns[2].listen();
  within(await k.told(p, one), 1000, 3500);
  assert.ok(ns[2].sent.includes(one));
});

// Why: a node that takes the dial and closes on what it is sent fails it as one that is down does.
on(3, "model: nodes that close on every append are not sent them in a loop", async (k, ns) => {
  const p = (await k.client()).producer("s0", "w0");
  for (const x of ns) x.says = "close";
  await k.put(p);
  await k.put(p);
  await sleep(1000);
  within(p.home.count, 4, 40);
  within(ns.reduce((n, x) => n + x.sent.length, 0), 4, 80);
  // (nor one ahead of the one before it, while they wait between two rounds)
  for (const x of ns) assert.ok(x.sent.every((b, i) => b === "w0 0" || x.sent[i - 1] === "w0 0"), `${x.sent}`);
});

// Why: this client alone does not reach the leader, and the node after it is frozen: each timeout
// must go on in turn, or the third node is never tried.
on(3, "model: a timeout goes on in turn to a node not tried yet", async (k, ns) => {
  const p = await started(k, await k.client({ rpcTimeoutMs: 300 }));
  ns[0].frozen = ns[1].frozen = true; // (node 2 goes on naming node 0)
  within(await k.told(p, await k.put(p)), 550, 700);
  assert.equal(p.home.at, 2);
});

// Why: after a move the turn may come to the node that has just failed: it is not its own next.
on(3, "model: a home that fails is not the next in its own turn", async (k, ns) => {
  const p = await started(k, await k.client());
  ns[0].frozen = true;
  k.elect(1, 2, 1, 2);
  within(await k.told(p, await k.put(p)), 75, 100);
  assert.equal(p.home.at, 1);
  ns[1].slow = 60_000;
  const one = await k.put(p);
  const count = p.home.count;
  await sleep(5);
  await ns[1].kill();
  within(await k.told(p, one), 5, 10);
  assert.deepEqual([p.home.at, p.home.count - count], [2, 1]);
});

// Why: a leader named that is down must not be tried first by every later append; and a client must
// not be locked out of a node it left once that is back and leads.
on(4, "model: a dead new home is left, and a recovered node is a home again", async (k, ns) => {
  const p = await started(k, await k.client());
  ns[0].frozen = true;
  k.elect(3, 2, 1, 2);
  await ns[3].kill();
  within(await k.told(p, await k.put(p)), 75, 150);
  const { at } = p.home;
  assert.ok(at === 1 || at === 2);
  for (let i = 0; i < 4; i++) within(await k.told(p, await k.put(p)), 0, 1);
  assert.equal(p.home.at, at);
  ns[0].frozen = false;
  k.elect(0, 3, 0, 1, 2);
  ns[at].frozen = true;
  within(await k.told(p, await k.put(p)), 75, 150);
  assert.equal(p.home.at, 0);
});

// Why: a home may be left while its dial is out: that dial's end is no word on the home the appends
// have now, and what waited for it is not sent there.
on(3, "model: a dial of a home left meanwhile moves and sends nothing", async (k, ns) => {
  for (const answers of [false, true]) {
    const c = await k.client({ to: [1, 2], rpcTimeoutMs: 300 });
    const p = c.producer("s0", `w${Number(answers)}`);
    for (const x of ns) x.sent.length = 0;
    if (answers) {
      ns[0].frozen = false;
      ns[0].hello = 200;
      ns[0].refuses = true; // (what it is asked comes late too)
    } else ns[0].frozen = true;
    k.elect(1, 2, 1, 2);
    const one = await k.put(p);
    const { count } = p.home;
    within(await k.told(p, one), 75, 130);
    await sleep(1000);
    assert.deepEqual([p.home.at, p.home.count - count], [1, 1]);
    assert.deepEqual(ns.map((x) => x.sent), [[], [one], []]);
  }
});

// Why: a node cut off from the others answers clients: what says that it no longer serves is whom it
// follows; a refusal to say follows nobody.
for (const its of [[0, 1], [null, 7], undefined] as const) {
  on(3, `model: a home cut off is left by what it names (${its ?? "it refuses to say"})`, async (k, ns) => {
    const p = await started(k, await k.client());
    ns[0].slow = 60_000;
    ns[0].follows = its && [...its];
    ns[0].refuses = !its;
    k.elect(1, 2, 1, 2);
    within(await k.told(p, await k.put(p)), 50, 60);
    assert.equal(p.home.at, 1);
  });
}

// Why: a leader that is slow is not failed: leaving it would double the load that slows it. And its
// producers ask together, not each.
on(3, "model: a slow leader keeps its appends, and its producers share the asks", async (k, ns) => {
  const c = await k.client();
  const ps: Producer[] = [];
  for (let w = 0; w < 8; w++) ps.push(await started(k, c, "s0", `w${w}`));
  let before = k.asked;
  ns[0].slow = 380;
  for (const p of ps) await k.put(p);
  for (const p of ps) await p.sync();
  assert.deepEqual(ns.map((x) => x.sent.length), [16, 0, 0]);
  assert.equal(k.asked - before, 2 * 7); // (the home and another, each 50 ms from 50 to 350)
  ns[0].slow = 90;
  before = k.asked;
  for (let i = 0; i < 30; i++) {
    await k.put(ps[0]);
    await sleep(10);
  }
  await ps[0].sync();
  assert.equal(k.asked - before, 2, "asked though appends are stored one after another");
});

// Why: another node that is down answers nothing at once, and that must not keep the home's own
// answer from being heard: a home that works would be left.
on(3, "model: a node that is down does not have a slow home left", async (k, ns) => {
  const c = await k.client(); // (node 1 follows node 0; node 2 is down)
  await ns[2].kill();
  ns[1].slow = 600;
  const p = await started(k, c, "s1");
  assert.equal(p.home.at, 1);
  assert.deepEqual(ns.map((x) => x.sent.length), [0, 1, 0]);
});

// Why: a node that takes a dial and says nothing holds each home that is to go there: dialled by one
// after another, the last waited a timeout for each before it.
on(3, "model: what waits for one dial is told together that it failed", async (k, ns) => {
  const c = await k.client({ to: [1, 2], rpcTimeoutMs: 300 });
  ns[0].frozen = true; // (and the others go on naming it)
  const ps = range(6).map((w) => c.producer("s0", `w${w}`));
  const ones: string[] = [];
  for (const p of ps) ones.push(await k.put(p));
  for (const [i, p] of ps.entries()) within(await k.told(p, ones[i]), 299, 450);
});

// Why: a socket that a frozen node no longer reads fills up. A write into it must hold up neither
// the move of what waits there, nor another producer's appends; and given up on, it is let go of.
on(3, "model: a full socket of a frozen home holds nothing up, and is closed", async (k, ns) => {
  const c = await k.client({ rpcTimeoutMs: 500 });
  const full = await started(k, c);
  const beside = await started(k, c, "s2", "w1");
  const conn = c.open(0)!;
  ns[0].frozen = true;
  k.elect(1, 2, 1, 2);
  const began = performance.now();
  for (let i = 0; i < 7; i++) await k.put(full, new Uint8Array(1 << 20));
  const one = await k.put(beside);
  within(performance.now() - began, 0, 1);
  within(await k.told(beside, one), 0, 1);
  within(await k.told(full, "w0 7"), 75, 100);
  assert.deepEqual(ns[1].sent, seqs("w0", ...range(7, 1)));
  assert.equal(conn.closed, false);
  await sleep(600);
  assert.equal(conn.closed, true);
});

// Why: in an election every node may say Unknown, and an append waits between two rounds: the new
// home may answer meanwhile.
on(3, "model: an append that waits between rounds hears its new home", async (k, ns) => {
  const p = (await k.client()).producer("s0", "w0");
  for (const x of ns) x.says = 3;
  const one = await k.put(p);
  await sleep(4000); // (the waits are half a second and more by now)
  const began = performance.now();
  ns[1].says = 0;
  k.elect(1, 2, 1, 2);
  await p.sync();
  within(k.stored.get(one)! - began, 0, 200);
  assert.equal(p.home.at, 1);
});

// Why: a node that refuses the question names nobody, and one that never does otherwise has no
// leader to name: it is not asked for as long as an append is late.
on(2, "model: nodes that refuse to say whom they follow are not asked on and on", async (k, ns) => {
  for (const x of ns) [x.refuses, x.slow] = [true, 600];
  await started(k, await k.client());
  assert.ok(k.asked <= 4, `${k.asked}`); // (two where the stream is, two whom they follow)
  assert.equal(ns[0].sent.length + ns[1].sent.length, 1);
});

// Why: nodes with no one leader say nothing of one: clients do as they did, and do not ask again and
// again. Once the nodes do name one (an upgrade), what waits there moves, in its order.
on(3, "model: nodes that say nothing of a leader are not asked, and keep their appends", async (k, ns) => {
  for (const x of ns) x.follows = undefined;
  const c = await k.client();
  const p = await started(k, c);
  const at = ns.findIndex((x) => x.sent.length);
  const { asked } = k;
  ns[at].slow = 1200;
  for (let i = 0; i < 3; i++) await started(k, c, "s0", "w0").catch(() => {}); // (new producers, asking where it is)
  assert.ok(k.asked <= asked + 3);
  const before = k.asked;
  for (let i = 0; i < 3; i++) {
    await k.put(p);
    await p.sync();
  }
  assert.equal(k.asked, before);
  assert.ok(ns.every((x) => x.i === at || !x.sent.length));
  await sleep(LEADERLESS);
  const others = range(3).filter((i) => i !== at);
  k.elect(others[1], 2, ...others);
  ns[at].frozen = true;
  for (let i = 0; i < 4; i++) await k.put(p);
  within(await k.told(p, "w0 4"), 50, 200);
  await k.put(p);
  await p.sync();
  assert.equal(p.home.at, others[1]);
  assert.deepEqual([ns[others[0]].sent, ns[others[1]].sent], [[], seqs("w0", 4, 5, 6, 7, 8)]);
  const sent = ns[at].sent.length;
  ns[at].frozen = false;
  await sleep(100);
  assert.deepEqual(ns[at].sent.slice(sent), seqs("w0", 4, 5, 6, 7), "sent there again");
});

// Why: a cluster taken back to nodes with no one leader: its producers do as they did, and follow
// again once one is named.
on(3, "model: a producer goes back as it was once no node names a leader", async (k, ns) => {
  const c = await k.client();
  const p = await started(k, c);
  for (const x of ns) x.follows = undefined;
  await sleep(LEADERLESS + 1000);
  ns[0].slow = 60;
  await k.put(p); // (asked of, late: none names one)
  await sleep(55);
  await k.put(p);
  assert.equal(p.home.out.size, 2, "one goes ahead of the one its home waits for");
  await p.sync();
  const { asked } = k;
  for (const x of ns) x.slow = 200;
  for (let i = 0; i < 3; i++) await k.put(p);
  assert.equal(p.home.out.size, 0);
  await p.sync();
  assert.equal(k.asked, asked);
  k.elect(0, 1, 0, 1, 2);
  await nodesOf(c, 0);
  for (let i = 0; i < 3; i++) await k.put(p);
  assert.equal(p.home.out.size, 3);
  await p.sync();
  assert.equal(k.stored.size, 9);
  assert.equal(ns.reduce((n, x) => n + x.sent.length, 0), 9);
});

// Why: a question that a node takes long over says nothing of its producers' appends: one that is not
// answered in its time has the client dial anew, and neither fails what others wait for on the
// connection, nor has an idle home that works left.
on(3, "model: a slow request that is no append has no home left, and fails no append", async (k, ns) => {
  const c = await k.client();
  const p = await started(k, c);
  const slow = () => assert.rejects(c.call(0, K.Control, ctlStream("ends", "s0")), TimeoutError);
  ns[0].control = 1600;
  await slow();
  within(await k.told(p, await k.put(p)), 0, 1);
  ns[0].slow = 20;
  const conn = c.open(0)!;
  const asked = slow();
  await sleep(1495);
  within(await k.told(p, await k.put(p)), 20, 21);
  await asked;
  assert.deepEqual([p.home.at, ns.map((x) => x.sent.length)], [0, [3, 0, 0]]);
  assert.ok(conn.closed && !c.open(0), "kept though it said nothing and nothing waits on it");
  // (the client's end is told at once to what waits on a connection let go)
  const late = slow();
  await sleep(1000);
  ns[0].slow = 60_000;
  const one = await k.put(p);
  await late;
  const told = toldAt(k, p, one);
  c.close();
  await assert.rejects(p.sync(), OutcomeUnknownError);
  within(await told, 500, 501);
});

// Why: a program busy for longer than the timeout finds the answers in the socket as it comes back:
// not read yet is not silence. (The nodes are in a thread of their own.)
test("model: a client whose own thread stalls leaves no home that answered", async () => {
  const w = new Worker(
    `import("node:worker_threads").then(async ({ parentPort }) => {
      const { Nodes } = await import(${JSON.stringify(new URL("./nodes.ts", import.meta.url).href)});
      parentPort.postMessage((await Nodes.start(3)).all.map((x) => x.addr));
    })`,
    { eval: true },
  );
  const c = Client.connect(await new Promise<string[]>((r) => w.once("message", r)), "tok", { rpcTimeoutMs: 500 });
  const p = c.producer("s0", "w0", { codec: Codec.None });
  try {
    for (let i = 0; i < 2; i++) {
      p.send(1n, "", "x");
      await (i ? p.flush() : p.sync());
    }
    await new Promise((r) => process.nextTick(r));
    for (const t = performance.now(); performance.now() - t < 1500; );
    await p.sync();
    assert.equal(p.home.at, 0);
  } finally {
    c.close();
    await w.terminate();
  }
});

// Why: a producer that only flushes has nobody waiting for its batches: late, they have the nodes
// asked all the same.
on(3, "model: a batch that is only flushed moves once a leader is named", async (k, ns) => {
  for (const x of ns) x.follows = undefined;
  const p = await started(k, await k.client());
  const at = ns.findIndex((x) => x.sent.length);
  await sleep(LEADERLESS);
  const others = range(3).filter((i) => i !== at);
  k.elect(others[1], 2, ...others);
  ns[at].frozen = true;
  const one = await k.put(p);
  await k.put(p);
  await sleep(200);
  within(k.took(one), 50, 130);
  assert.deepEqual(ns[others[1]].sent, seqs("w0", 1, 2));
});

// Why: a node of an older protocol was sent nothing: it is one that refuses the dial, also for a
// batch sent there before any node named a leader.
on(3, "model: a batch out at an older node before a leader is named goes on", async (k, ns) => {
  const c = await k.client({ to: [] });
  const at = c.preferred("s0");
  ns[at].protocol = 1;
  const others = ns.filter((x) => x.i !== at);
  await Promise.all(others.map((x) => x.kill()));
  const p = c.producer("s0", "w0");
  await k.put(p);
  await Promise.all(others.map((x) => x.listen()));
  await k.put(p);
  await p.sync();
  assert.equal(p.inFlight, 0);
});

// Why: a caller that waits in short steps has each of them try a node: begun again after the first
// each time, two frozen nodes keep the third from ever being tried.
on(3, "model: short waits go on to the node after the last one tried", async (k, ns) => {
  for (const x of ns) x.follows = undefined;
  const p = await started(k, await k.client({ rpcTimeoutMs: 300, appendDeadlineMs: 200 }));
  const at = ns.findIndex((x) => x.sent.length);
  ns[at].frozen = ns[(at + 1) % 3].frozen = true;
  await k.put(p);
  for (let i = 0; i < 2; i++) await assert.rejects(p.sync(), StillInFlightError);
  await p.sync();
  assert.deepEqual(ns[(at + 2) % 3].sent, seqs("w0", 1));
});

// Why: no deadline is a deadline: a timer of more ms than it takes fires at once.
for (const follows of [true, false]) {
  on(3, `model: a deadline further than a timer goes is waited for (${follows ? "a leader" : "none"} named)`, async (k, ns) => {
    for (const x of ns) [x.slow, x.follows] = [40, follows ? [0, 1] : undefined];
    for (const appendDeadlineMs of [Infinity, 2 ** 31]) await started(k, await k.client({ appendDeadlineMs }));
  });
}

// ---- one outcome ----

// Why: in an election the nodes may name each other for a while: a new leader that does not know it
// yet, an old one that still names itself. All that waits is not sent to and fro as fast as they answer.
on(3, "model: nodes that name each other are not moved between as fast as they answer", async (k, ns) => {
  const p = await started(k, await k.client());
  ns[0].follows = [null, 2];
  ns[1].follows = [1, 1];
  ns[2].follows = [0, 2];
  const sent = () => ns.reduce((n, x) => n + x.sent.length, 0) - 1;
  for (const x of ns) {
    x.slow = 60_000;
    x.last = () => {
      if (sent() > 200) for (const y of ns) y.frozen = true; // (no time passes in a loop: it is ended here)
    };
  }
  await k.put(p);
  await sleep(1000);
  assert.ok(sent() > 2 && sent() <= 22, `sent ${sent()} times`);
});

// Why: a refusal says that nothing of the batch is stored, which an attempt left behind at a silent
// home may belie: told so, a caller would store its events twice.
on(3, "model: a refusal where the home went silent is an outcome unknown", async (k, ns) => {
  const p = await started(k, await k.client({ rpcTimeoutMs: 500 }));
  ns[0].frozen = true;
  k.elect(1, 2, 1, 2);
  ns[1].says = 4;
  const { epoch } = p;
  const one = await k.put(p);
  await sleep(200);
  k.elect(2, 3, 1, 2); // (a home come to later is not sent what was refused)
  ns[1].follows = undefined;
  const told = toldAt(k, p, one);
  await assert.rejects(p.sync(), (e) => e instanceof OutcomeUnknownError && e.refused === "rejected");
  assert.ok(p.epoch > epoch && p.inFlight === 0);
  within(await told, 499, 501); // (the attempt left behind was waited for)
  assert.deepEqual(ns[2].sent, []);
  ns[p.home.at].says = 4;
  await k.put(p);
  await assert.rejects(p.sync(), RefusedError); // (with no other attempt out it is a refusal)
});

// Why: a batch refused waits only for an attempt that may have stored it: sent on, it would be stored
// behind the caller's back.
on(4, "model: a refused batch is sent to no home come to later", async (k, ns) => {
  const p = await started(k, await k.client({ to: [0, 1, 2], rpcTimeoutMs: 500 }));
  ns[0].frozen = true;
  [ns[1].says, ns[1].slow, ns[3].hello] = [4, 150, 300];
  k.elect(1, 2, 1);
  k.elect(3, 3, 2);
  const one = await k.put(p);
  await sleep(80);
  k.elect(3, 3, 1);
  await sleep(120);
  assert.equal(p.home.at, 3); // (refused while its next home is dialled)
  const told = toldAt(k, p, one);
  await assert.rejects(p.sync(), OutcomeUnknownError);
  within(await told, 499, 501);
  await sleep(500);
  assert.deepEqual([ns[1].sent, ns[2].sent, ns[3].sent], [seqs("w0", 1), [], []]);
});

// Why: a batch out at its new home and on its way from node to node too: what one of them says ends
// both, or it is sent to nodes that nobody waits for.
on(4, "model: a batch that goes on by itself stops once it is told or refused", async (k, ns) => {
  for (const [says, slow] of [[4, 150], [0, 60_000]]) {
    const c = await k.client({ rpcTimeoutMs: 500 });
    const p = c.producer("s0", `w${says}`);
    k.elect(null, 1, 0);
    k.elect(3, 2, 1, 2, 3);
    [ns[0].says, ns[1].says, ns[1].slow] = [3, says, slow];
    ns[3].slow = says ? 60_000 : 0;
    const one = await k.put(p);
    await sleep(100);
    assert.equal(p.home.at, 3);
    assert.ok([0, 1, 3].every((i) => ns[i].sent.includes(one)));
    if (says) {
      const told = toldAt(k, p, one);
      await assert.rejects(p.sync(), OutcomeUnknownError);
      within(await told, 499, 600);
    } else await p.sync();
    await sleep(1000);
    assert.deepEqual(ns[2].sent, []);
  }
});

// Why: an answer without an outcome is no reason to wait for the attempt left at a frozen node: not
// from the new home, nor from a node the batch went on to by itself.
on(3, "model: what the new home does not know goes on though the old one is silent", async (k, ns) => {
  const p = await started(k, await k.client());
  ns[0].frozen = true;
  ns[1].says = 3;
  k.elect(1, 2, 1, 2);
  within(await k.told(p, await k.put(p)), 75, 100);
  assert.deepEqual(ns[2].sent, seqs("w0", 1));
});
on(4, "model: a batch goes on from its newest attempt, whatever older ones wait for", async (k, ns) => {
  const p = (await k.client()).producer("s0", "w0");
  k.elect(null, 1, 0);
  k.elect(2, 2, 1, 2, 3);
  ns[0].says = ns[2].says = 3; // (it goes on by itself, to node 1, which is silent; its home moves)
  ns[1].slow = 60_000;
  within(await k.told(p, await k.put(p)), 50, 150);
  assert.ok(ns.every((x) => x.sent.includes("w0 0")));
});

// Why: a newer attempt is out, or it is stored: another copy is only work for a node.
on(4, "model: a batch is sent no further for an older attempt, or once it is stored", async (k, ns) => {
  [ns[0].says, ns[0].slow, ns[1].slow] = [3, 300, 600];
  k.elect(1, 2, 1, 2, 3);
  await started(k, await k.client());
  assert.deepEqual(ns.map((x) => x.sent.length), [1, 1, 0, 0]);
  k.elect(null, 1, 0);
  [ns[0].says, ns[0].slow, ns[3].hello] = [0, 150, 300];
  k.elect(3, 3, 1, 2, 3);
  const p = (await k.client({ to: [0, 1, 2] })).producer("s0", "w1");
  within(await k.told(p, await k.put(p)), 150, 151);
  assert.equal(p.home.at, 3);
  await sleep(1000);
  assert.deepEqual(ns[3].sent, [], "sent though it was stored while its next home was dialled");
});

// Why: nodes that all answer at once that they do not know would be sent it without end.
on(3, "model: a batch no node knows the outcome of is not sent in a loop", async (k, ns) => {
  const p = (await k.client()).producer("s0", "w0");
  for (const x of ns) x.says = 3;
  await k.put(p);
  await sleep(1000);
  within(ns.reduce((n, x) => n + x.sent.length, 0), 9, 30);
});

// Why: a home that refused the dial was sent nothing: told an outcome unknown, a caller would not
// send again events that no node has.
on(3, "model: a refusal after a dial refused is a refusal", async (k, ns) => {
  const p = (await k.client({ to: [1, 2] })).producer("s0", "w0");
  await ns[0].kill();
  ns[1].says = 2;
  await k.put(p);
  await assert.rejects(p.sync(), (e) => e instanceof RefusedError && e.reason === "conflict");
});

// Why: an earlier attempt still counts: the home left answers late that it stored the batch, and the
// new one does not answer.
on(3, "model: an answer that comes late from the home left counts", async (k, ns) => {
  const p = await started(k, await k.client());
  ns[0].frozen = true;
  ns[1].slow = 60_000;
  k.elect(1, 2, 1, 2);
  await k.put(p);
  await sleep(200);
  assert.deepEqual(ns[1].sent, seqs("w0", 1));
  const began = performance.now();
  ns[0].frozen = false;
  await p.sync();
  within(performance.now() - began, 0, 1);
});

// Why: an append the home answered without an outcome, and that went on alone to another node, is
// not the home's, and one the home stores is, also one that went on alone round the nodes and back
// to it: counted the other way round, appends at a home whose every append went elsewhere were never
// late, and it was never left.
on(3, "model: only the home's own attempt is its store", async (k, ns) => {
  ns[0].says = 3;
  const p = await started(k, await k.client());
  assert.deepEqual(ns.map((x) => x.sent.length), [1, 1, 0]);
  const st = p.home.stores;
  assert.ok(st.home === -Infinity && st.elsewhere < Infinity, JSON.stringify(st));
  ns[0].says = 0;
  await k.put(p);
  await p.sync();
  assert.ok(st.home > -Infinity && st.elsewhere === Infinity, JSON.stringify(st));
  [ns[0].says, ns[0].saysOnce] = [3, true];
  await ns[1].kill();
  await ns[2].kill();
  const before = st.home;
  await k.put(p);
  await p.sync();
  assert.ok(ns[0].sent.length === 4 && st.home > before, `${ns[0].sent}: ${JSON.stringify(st)}`);
});

// Why: an ack of the home left, after the move, is not the new home's, and the new home's own ack
// of the same append, after it, is: counted the other way round, a new home that works would be
// late, and one that does not would not.
on(3, "model: the home left acks for another node, and the new home after it for itself", async (k, ns) => {
  const p = await started(k, await k.client());
  const st = p.home.stores;
  const before = st.home;
  ns[0].frozen = true;
  ns[1].slow = 300;
  k.elect(1, 2, 1, 2);
  await k.put(p);
  await sleep(200);
  assert.deepEqual(ns[1].sent, seqs("w0", 1));
  ns[0].frozen = false;
  await p.sync();
  assert.equal(st.home, before);
  await sleep(200);
  assert.ok(st.home > before, JSON.stringify(st));
});

// Why: an ack that the home left sends late, of an append the new home stored already, is not the
// new home's: counted as its own, a new home whose appends go elsewhere would never be late.
on(3, "model: a late ack of the home left is not the new home's own", async (k, ns) => {
  const p = await started(k, await k.client());
  const st = p.home.stores;
  ns[0].frozen = true;
  k.elect(1, 2, 1, 2);
  await k.put(p);
  await p.sync();
  const was = st.home;
  assert.deepEqual(ns[1].sent, seqs("w0", 1));
  await sleep(10);
  ns[0].frozen = false;
  await sleep(200);
  assert.deepEqual(ns[0].sent, seqs("w0", 0, 1));
  assert.equal(st.home, was, JSON.stringify(st));
});

// Why: what another node took before the home moved says nothing of the new home, nor one long
// before an append that begins with none waiting: kept, those appends were late at once.
on(3, "model: a move or a pause forgets what another node took", async (k, ns) => {
  ns[0].says = 3;
  const p = await started(k, await k.client());
  const st = p.home.stores;
  assert.ok(st.elsewhere < Infinity);
  [ns[0].says, ns[0].slow] = [0, 60_000];
  await sleep(LATE);
  await k.put(p);
  assert.equal(st.elsewhere, Infinity, JSON.stringify(st));
  st.stored(false, performance.now(), performance.now());
  p.home.go(1);
  assert.equal(st.elsewhere, Infinity, JSON.stringify(st));
});

// Why: a producer whose appends begin at another home (`#toHome`) starts it as `go` starts one: what
// another node took is forgotten, and the home is counted anew, so a late ack of the home left is
// not the new one's own (Rust's `a_late_ack_of_the_home_left_is_not_the_new_home_s_own`).
on(3, "model: a first home begun again is a home of its own", async (k) => {
  const p = await started(k, await k.client());
  const st = p.home.stores;
  const was = p.home.count;
  st.stored(false, performance.now(), performance.now());
  p.home.begin(1);
  assert.deepEqual([st.elsewhere, st.took, p.home.count], [Infinity, Infinity, was + 1], JSON.stringify(st));
});

// Why: what a home answers without an outcome is that batch's to take elsewhere, and the node that
// then takes it is not the home.
on(3, "model: an answer without an outcome takes that batch on, and leaves the home", async (k, ns) => {
  ns[0].says = 3;
  const p = await started(k, await k.client());
  assert.deepEqual(ns.map((x) => x.sent.length), [1, 1, 0]);
  ns[0].says = 0;
  await k.put(p);
  await p.sync();
  assert.deepEqual(ns.map((x) => x.sent.length), [2, 1, 0]);
  assert.equal(p.home.at, 0);
});

// Why: a home that is heard while it takes longer than the timeout over a batch is at work: that
// batch goes on to another node, and the producer's others stay; its connection too, which a
// request that timed out or was refused must not close either.
on(3, "model: a home that is heard is not left, nor its connection closed, for a batch that timed out", async (k, ns) => {
  const c = await k.client({ rpcTimeoutMs: 300 });
  const conn = c.open(0)!;
  const p = c.producer("s0", "w0");
  ns[0].slow = 60_000;
  const one = await k.put(p);
  await assert.rejects(c.call(0, K.Control, ctlStream("nodes", "other")), RemoteError);
  await assert.rejects(c.call(0, K.Append, append("w9")), TimeoutError); // (the home answers what it is asked meanwhile)
  within(await k.told(p, one), 299, 301);
  assert.equal(p.home.at, 0);
  assert.ok(c.open(0) === conn && !conn.closed);
});
on(3, "model: where no leader is named a timeout drops the connection, though it was heard", async (k, ns) => {
  for (const x of ns) x.follows = undefined;
  const c = await k.client({ rpcTimeoutMs: 300 });
  ns[0].slow = 60_000;
  const call = assert.rejects(c.call(0, K.Append, append("w9")), TimeoutError);
  await sleep(100);
  await nodesOf(c, 0);
  await call;
  assert.equal(c.open(0), undefined);
});

// Why: a caller told "refused" writes the event again: once an attempt ended without an outcome it
// may be stored, in whatever order the others end, and however the batch is sent.
on(3, "props: a batch that may be stored is never told refused", async (k, ns) => {
  const r = rng(5);
  const pick = <T>(of: readonly T[]): T => of[r(of.length)];
  const told = [0, 0, 0];
  for (let w = 0; w < 120; w++) {
    for (const x of ns) {
      x.follows = w % 3 ? [pick([null, 0, 1, 2]), r(3)] : undefined;
      x.says = pick([0, 3, 4, 4, "error", "short"] as const);
      x.slow = pick([0, 0, 60, 120, 600]);
      x.sent.length = x.outcomes.length = 0;
    }
    const c = await k.client({ rpcTimeoutMs: 300, appendDeadlineMs: 400 });
    const p = c.producer("s0", `w${w}`);
    await k.put(p);
    if (r(6) === 0) setTimeout(() => c.close(), r(200));
    for (let i = 0; i < 4; i++) {
      const e = await p.sync().then(() => undefined, (e: unknown) => e);
      if (e instanceof StillInFlightError) continue; // (sent again)
      if (e === undefined) told[0]++;
      else if (e instanceof RefusedError) {
        told[1]++;
        for (const x of ns) assert.deepEqual(x.outcomes, x.sent.map(() => 4), `w${w}: refused, and may be stored`);
      } else {
        told[2]++;
        assert.ok(e instanceof OutcomeUnknownError, `w${w}: ${e}`);
      }
      break;
    }
    c.close();
  }
  assert.ok(Math.min(...told) > 5, `${told}`);
});

// Why: the attempts end in any order: the one that may have stored it may end last; and an answer
// that does not read says nothing, on every path.
on(3, "model: a refusal beside an answer that does not read is an outcome unknown", async (k, ns) => {
  let c = await k.client();
  let p = c.producer("s0", "w0");
  [ns[0].says, ns[0].slow, ns[1].says] = ["short", 300, 4];
  k.elect(1, 2, 1, 2);
  const told = toldAt(k, p, await k.put(p));
  await assert.rejects(p.sync(), OutcomeUnknownError);
  within(await told, 299, 301);
  for (const x of ns) [x.follows, x.says, x.slow] = [undefined, 4, 0];
  c = await k.client();
  p = c.producer("s0", "w1");
  ns[c.preferred("s0")].says = "short";
  await assert.rejects(c.append("s0", "w2", 1n, 0n, EV), (e) => e instanceof OutcomeUnknownError && e.refused === "rejected");
  const many = await c.appendMany([{ stream: "s0", writer: "w3", epoch: 1n, firstSeq: 0n, events: EV }]);
  assert.ok(many[0] instanceof OutcomeUnknownError);
});

// Why: a batch whose answer was read is stored, though that is not settled yet as the connection's
// end moves its home: sent again, it is work for a node, and may be told unknown.
on(2, "model: an answer read is settled before a move sends its batch again", async (k, ns) => {
  const c = await k.client();
  const p = await started(k, c);
  const [sock] = ns[0].socks;
  ns[0].slow = 60_000;
  // (in one write: the answer to another request, that of the batch, and what is no frame)
  ns[0].last = (id) => sock.write(Buffer.concat([encodeFrame(K.Ack, id, ack(0)), encodeFrame(K.Ack, id + 1, ack(0)), Buffer.alloc(13, 255)]));
  const one = p.home.give(append("w0", 1), newTries(), performance.now()); // (sent behind the next)
  const more = c.open(0)!.request(K.Append, append("w0", 2), 1000).then(() => {
    assert.ok(p.home.out.has(one), "settled already: this reaches nothing");
    // (the first has its home left; the next, given before that is sent anything, stays behind it)
    return Promise.all([3, 4].map((s) => p.home.give(append("w0", s), newTries(), performance.now()).told));
  });
  assert.deepEqual(await Promise.all([one.told, more]), [null, [null, null]]);
  assert.equal(p.home.at, 1);
  assert.deepEqual(ns[1].sent, seqs("w0", 3, 4));
});

// Why: an answer that does not read is no word that nothing is stored: not at the deadline, nor once
// the client is closed.
for (const follows of [true, false]) {
  on(2, `model: an answer that does not read is an outcome unknown to the end (${follows ? "a leader" : "none"} named)`, async (k, ns) => {
    for (const x of ns) [x.says, x.follows] = ["short", follows ? [0, 1] : undefined];
    const c = await k.client({ appendDeadlineMs: 2000 });
    await assert.rejects(c.append("s0", "w0", 1n, 0n, EV), OutcomeUnknownError);
    const p = c.producer("s0", "w1");
    await k.put(p);
    await assert.rejects(p.sync(), (e) => e instanceof StillInFlightError && e.mayBeStored);
    const waits = assert.rejects(p.sync(), OutcomeUnknownError);
    await sleep(20);
    c.close();
    await waits;
  });
}

// Why: a batch waits from when it was flushed, not from when its caller comes to wait for it: each
// wait would add its own to what a silent node costs.
on(3, "model: a batch's time runs from its flush", async (k, ns) => {
  for (const x of ns) x.follows = undefined;
  const c = await k.client({ appendDeadlineMs: 700 });
  const p = await started(k, c);
  const at = ns.findIndex((x) => x.sent.length);
  await sleep(LEADERLESS);
  const others = range(3).filter((i) => i !== at);
  k.elect(others[1], 2, ...others);
  ns[at].frozen = true;
  let one = await k.put(p);
  await sleep(100);
  within(await k.told(p, one), 75, 100);
  for (const x of ns) x.frozen = true;
  one = await k.put(p);
  await sleep(400);
  await assert.rejects(p.sync(), StillInFlightError);
  within(performance.now() - k.flushed.get(one)!, 699, 701);
});

// Why: a node that closes on the hello, or whose dial the client's own end cuts short, was sent
// nothing: a refusal elsewhere is a refusal, and the client's end is no outcome unknown.
on(2, "model: a dial cut short sent nothing", async (k, ns) => {
  let p = (await k.client({ to: [1] })).producer("s0", "w0");
  ns[0].hello = 60_000;
  ns[1].says = 4;
  const one = await k.put(p);
  await sleep(10);
  await ns[0].kill();
  await assert.rejects(p.sync(), RefusedError);
  assert.deepEqual(ns.map((x) => x.sent), [[], [one]]);
  await ns[0].listen();
  const c = await k.client({ to: [1], rpcTimeoutMs: 200 });
  p = c.producer("s0", "w1");
  await k.put(p);
  const waits = assert.rejects(p.sync(), ClosedError);
  await sleep(10);
  c.close();
  await waits;
});

// Why: a client closed leaves its appends at nodes that may store them: they are told so, on both
// paths, those of a home that waits between rounds too; and one that was sent nothing is not.
for (const follows of [true, false]) {
  on(2, `model: a client closed tells its appends (${follows ? "a leader" : "none"} named)`, async (k, ns) => {
    if (!follows) for (const x of ns) x.follows = undefined;
    const c = await k.client();
    const p = await started(k, c);
    const q = await started(k, c, "s0", "w1");
    for (const x of ns) x.frozen = true;
    for (let i = 0; i < 4; i++) await k.put(p);
    const alone = c.append("s0", "w2", 1n, 0n, EV);
    const waits = [assert.rejects(p.sync(), OutcomeUnknownError), assert.rejects(alone, OutcomeUnknownError)];
    await sleep(120);
    c.close();
    const began = performance.now();
    await Promise.all(waits);
    within(performance.now() - began, 0, 1);
    await k.put(q);
    await assert.rejects(q.sync(), ClosedError);
  });
}

// Why: an owner's append, or a delete, that is out as the client closes may take effect: told closed,
// its caller would take it for not done.
on(2, "model: an owner's append and a delete out as the client closes are outcomes unknown", async (k, ns) => {
  let c = await k.client();
  const o = await Owner.takeover(c, "s0", 1n);
  for (const x of ns) x.silent = true;
  const append = () => o.append([{ timeUs: 1n, payload: "x" }]);
  const waits = [append(), c.delete("s0")].map((p) => assert.rejects(p, OutcomeUnknownError));
  await sleep(10);
  c.close();
  await Promise.all(waits);
  await assert.rejects(append(), OutcomeUnknownError); // (none after it)
  for (const x of ns) x.silent = false;
  c = await k.client();
  const other = await Owner.takeover(c, "s0", 2n);
  c.close();
  await assert.rejects(other.append([{ timeUs: 1n, payload: "x" }]), ClosedError); // (sent nothing)
  await assert.rejects(c.delete("s0"), ClosedError);
});

// ---- what it costs ----

/** How many elements `of` visits of any array, set or map (as long as it iterates them). */
async function visits(of: () => Promise<unknown> | void): Promise<number> {
  let n = 0;
  const undo: (() => void)[] = [];
  for (const proto of [Array.prototype, Set.prototype, Map.prototype] as unknown as Record<string | symbol, (...a: unknown[]) => unknown>[]) {
    for (const name of [Symbol.iterator, "values", "keys", "entries", "forEach", "some", "every", "find", "findIndex", "filter", "map", "reduce", "indexOf", "includes", "slice", "splice"]) {
      const was = Object.getOwnPropertyDescriptor(proto, name);
      if (!was) continue;
      const f = was.value as (...a: unknown[]) => unknown;
      const by = function (this: unknown, ...a: unknown[]): unknown {
        const out = f.apply(this, a);
        const next = (out as { next?: () => unknown } | undefined)?.next;
        if (typeof next !== "function") n += ((name === "slice" ? out : this) as unknown[]).length ?? (this as Set<unknown>).size;
        else (out as { next: () => unknown }).next = () => (n++, next.call(out));
        return out;
      };
      Object.defineProperty(proto, name, { ...was, value: by });
      undo.push(() => Object.defineProperty(proto, name, was));
    }
  }
  try {
    await of();
  } finally {
    for (const u of undo) u();
  }
  return n;
}

// Why: a walk over what waits, for each append begun, sent, acknowledged or given up, makes a
// producer with much in flight slow; only a move sends it all again.
on(3, "model: an append costs the same however many wait", async (k, ns) => {
  for (const slow of [20, 600]) { // (acknowledged; and given up at the home, which is heard, and sent on)
    const steps = async (n: number): Promise<number> => {
      const c = await k.client({ rpcTimeoutMs: 500 });
      const p = c.producer("s0", "w0");
      ns[0].slow = 0;
      await nodesOf(c, 0);
      ns[0].slow = slow;
      const bodies = range(n).map((i) => append("w0", i));
      let outs: Promise<unknown>[] = [];
      const begun = await visits(() => void (outs = bodies.map((b) => p.home.give(b, newTries(), performance.now()).told)));
      // (acknowledged: what the nodes' side and the test visit is per append too)
      const ended = await visits(() => Promise.all(outs));
      c.close();
      return begun + ended;
    };
    const few = await steps(50);
    const many = await steps(800);
    assert.ok(many <= 16 * few * 1.5, `${slow}: ${few} visited of 50, ${many} of 800`);
  }
  ns[0].slow = 60_000;
  const p = (await k.client()).producer("s0", "w1");
  const each: number[] = [];
  for (let i = 0; i < 120; i++) each.push(await visits(() => k.put(p))); // (the window has room for 128)
  assert.ok(Math.max(...each.slice(100)) <= Math.max(...each.slice(5, 20)) + 20, `${each}`);
});

// Why: a client of one node has nobody else to ask, and its appends nowhere to go: they are sent
// again there once it is back, and told in flight still at their deadline.
on(1, "model: a client of one node asks nobody", async (k, ns) => {
  const p = await started(k, await k.client({ appendDeadlineMs: 500 }));
  const { asked } = k;
  ns[0].slow = 200;
  await k.put(p);
  await p.sync();
  assert.equal(k.asked, asked);
  ns[0].slow = 0;
  await ns[0].kill();
  let one = await k.put(p);
  await sleep(100);
  await ns[0].listen();
  within(await k.told(p, one), 100, 300); // (the fourth wait, begun by then, is 200 at most)
  await ns[0].kill();
  await sleep(10);
  one = await k.put(p);
  await assert.rejects(p.sync(), (e) => e instanceof StillInFlightError && !e.mayBeStored);
  within(performance.now() - k.flushed.get(one)!, 499, 510);
  assert.equal(p.inFlight, 1);
  await ns[0].listen();
  await sleep(1000); // (it waits as long between two rounds by now)
  await p.sync();
  assert.equal(ns[0].sent.at(-1), one);
  ns[0].frozen = true;
  await k.put(p);
  await assert.rejects(p.sync(), (e) => e instanceof StillInFlightError && e.mayBeStored);
});

// ---- where it starts, and whom it knows ----

// Why: where nodes name their leader a producer starts at the node they list first, whatever its
// writer; another is asked after 25 ms if one does not answer, or its first append waits a timeout.
on(3, "model: a producer starts at the node listed first", async (k, ns) => {
  const c = await k.client();
  for (let w = 0; w < 8; w++) await started(k, c, "s2", `w${w}`);
  assert.equal(ns[2].sent.length, 8);
  ns[c.preferred("s2")].frozen = true;
  const p = c.producer("s2", "w8");
  const began = performance.now();
  await k.put(p);
  within(performance.now() - began, ANSWERS, ANSWERS + 1);
  assert.equal(p.home.at, 2);
});

// Why: a producer that no node told where its stream is asks again with its next batch: the answer
// is where it starts, not a reason to leave the leader its appends moved to.
on(3, "model: where a stream is, learnt late, moves no home", async (k, ns) => {
  const c = await k.client();
  await nodesOf(c, 0);
  const at = c.preferred("s2");
  const others = range(3).filter((i) => i !== at);
  const leader = others.find((i) => i !== 2)!;
  for (const x of ns) x.refuses = true;
  ns[at].slow = 60_000;
  const p = c.producer("s2", "w0");
  await k.put(p);
  for (const i of others) ns[i].refuses = false;
  k.elect(leader, 2, ...others);
  await p.sync();
  assert.equal(p.home.at, leader);
  await k.put(p);
  await p.sync();
  assert.equal(p.home.at, leader);
  assert.deepEqual(ns[at].sent, seqs("w0", 0));
});

// Why: a producer goes on in a new epoch after a refusal, the batches of the old one told refused
// already: a home that moves must not send them again.
on(3, "model: batches past a refused one do not move", async (k, ns) => {
  const p = (await k.client()).producer("s0", "w0");
  ns[0].says = 2;
  await k.put(p);
  await sleep(10);
  ns[0].slow = 60_000;
  for (let i = 0; i < 3; i++) await k.put(p);
  await assert.rejects(p.sync(), RefusedError);
  await ns[0].kill();
  await k.put(p);
  await p.sync();
  assert.deepEqual(ns[1].sent, seqs("w0", 0));
  // (its home stays too, and its order)
  ns[1].says = 4;
  for (let i = 0; i < 2; i++) await k.put(p);
  await assert.rejects(p.sync(), RefusedError);
  ns[1].says = 0;
  ns[1].sent.length = 0;
  for (let i = 0; i < 3; i++) await k.put(p);
  await p.sync();
  assert.deepEqual([p.home.at, ns[1].sent, ns[2].sent], [1, seqs("w0", 0, 1, 2), []]);
});

// Why: a client is given some of the nodes, or knows one by another address than the others do: nodes
// are told apart by their ids, and a leader it was not given is learnt and followed, not read as nobody.
on(3, "model: a leader is known by its id, and one never heard of is learnt", async (k, ns) => {
  const c = await k.client({ of: 2 });
  const p = await started(k, c);
  const f = c.following;
  const read = (i: number) => f.whom(i, parseJson(new TextEncoder().encode(JSON.stringify(ns[i].names("s0")))));
  for (const i of [0, 1]) await f.ask(i, "s0"); // (each says its own id)
  assert.deepEqual(read(0), said(0, 1));
  assert.deepEqual([c.count, c.size, c.nodes.length], [3, 2, 2]);
  ns[1].alias = true;
  assert.deepEqual(read(1), said(0, 1), "a second address of node 0 is node 0");
  ns[1].alias = false;
  await f.ask(1, "s0");
  ns[0].frozen = true;
  k.elect(2, 2, 1, 2);
  within(await k.told(p, await k.put(p)), 75, 100);
  assert.equal(p.home.at, 2);
  assert.deepEqual(ns[2].sent, seqs("w0", 1));
  // (a read is not asked of it, nor counts it among those the client was given)
  const { its } = await c.readers("s2", 1);
  assert.deepEqual(its.sort(), [0, 1]);
});

// Why: an answer that does not read must not end the asking, which would leave the appends at a
// silent home.
test("props: whatever a node names is read as a node or nobody", () => {
  const c = Client.connect(["tcp://a:1", "tcp://b:1"], "t");
  const read = (nodes: string, follows: string) => c.following.whom(0, parseJson(new TextEncoder().encode(`{"op":"nodes","nodes":${nodes},"follows":${follows}}`)));
  const ns = '[{"id":7,"addr":""},{"id":8,"addr":"tcp://b:1"},{"id":6},3,{"id":5,"addr":"no address"}]';
  for (const [f, want] of [
    ['{"leader":8,"term":3}', said(1, 3)],
    ['{"leader":7,"term":4}', said(0, 4)],
    ['{"leader":6,"term":3}', said(null, 3)],
    ['{"leader":5,"term":3}', said(null, 3)],
    ['{"leader":99,"term":3}', said(null, 3)],
    ['{"leader":null,"term":18446744073709551615}', { leader: undefined, term: 2n ** 64n - 1n }],
    ['{"leader":8,"term":-1}', undefined],
    ['{"leader":8}', undefined],
    ["null", undefined],
    ["[]", undefined],
  ] as const) {
    assert.deepEqual(read(ns, f), want, f);
  }
  for (const odd of ["null", "3", "{}", "[[]]"]) assert.deepEqual(read(odd, '{"leader":8,"term":3}'), said(null, 3));
  assert.equal(c.count, 2);
});

// Why: an address is a node's word: one that cannot be dialled at all must not end what dials it, and
// leave the appends waiting for ever.
on(3, "model: a leader at an address that cannot be dialled is one that refuses the dial", async (k, ns) => {
  const p = await started(k, await k.client({ of: 2 }));
  ns[0].frozen = true;
  await ns[2].kill();
  ns[2].addr = `tcp://${"a".repeat(70)}.invalid:1`;
  k.elect(2, 2, 1);
  await k.put(p);
  await p.sync();
  assert.deepEqual(ns[1].sent, seqs("w0", 1));
});

// Why: in a rolling upgrade some nodes name a leader and some do not: as long as one does, homes
// move. With none, clients do as they did.
test("model: nodes have no leader only while none of them names one", () =>
  clocked(async () => {
    const f = new Following(Client.connect(["tcp://a:1"], "t"));
    const is = (leads: boolean, unasked: boolean) => assert.deepEqual([f.leads(), f.unasked()], [leads, unasked]);
    is(false, false); // (not asked yet)
    f.heard(false);
    is(false, true);
    f.heard(true);
    is(true, false);
    f.heard(false);
    is(true, false);
    await sleep(9000);
    f.heard(false);
    await sleep(1500);
    is(false, true);
    await sleep(9000);
    is(false, false);
    f.heard(true);
    await sleep(40_000);
    is(true, false); // (it was the last to answer)
  }));

// Why: no answer is not "nobody", or a node that is down would speak for the home; and where a leader
// was ever named, a node that refuses to say does not end the following.
on(2, "model: a node that does not answer says nothing, and a refusal takes nothing back", async (k, ns) => {
  const f = (await k.client()).following;
  assert.deepEqual(await f.ask(0, "s0"), { said: said(0, 1) });
  await ns[1].kill();
  await sleep(LEADERLESS + 1000);
  assert.equal(await f.ask(1, "s0"), undefined);
  ns[0].refuses = true;
  assert.deepEqual(await f.ask(0, "s0"), { said: said(null, 0) });
  assert.deepEqual([f.leads(), f.unasked()], [true, false]);
});

// Why: only a producer's appends have a home: an append of an identity the caller chose begins at the
// stream's preferred node, whoever leads and wherever the producers went.
on(3, "model: an append that is no producer's goes as before", async (k, ns) => {
  const c = await k.client();
  await started(k, c);
  for (const x of ns) x.sent.length = 0;
  const at = c.preferred("s0");
  ns[at].slow = 400;
  k.elect((at + 1) % 3, 2, 0, 1, 2);
  await c.append("s0", "w1", 1n, 0n, EV);
  assert.deepEqual(ns.map((x) => x.sent.length), range(3).map((i) => Number(i === at)));
});

// ---- all of it at once ----

// Why: one node fails while producers send, and the others elect a leader a while later. No batch
// waits long past that; every node was sent each producer's batches in their order; and a home that
// works is never left (the Follow model's Ends and Once, at the code).
for (let seed = 0; seed < 30; seed++) {
  const r = rng(seed);
  const n = 3 + r(3);
  on(n, `props: no append waits long for a failed node, and none leaves one that works (${seed})`, async (k, ns) => {
    const c = await k.client();
    await nodesOf(c, 0);
    const fails = seed % 2 ? r(n) : 0;
    const [slow, elected, at] = [r(40), r(150), 5 + r(195)];
    for (const x of ns) x.slow = slow;
    const fault = async () => {
      await sleep(at);
      if (seed % 3 === 0) ns[fails].frozen = true;
      else if (seed % 3 === 1) await ns[fails].kill();
      else {
        ns[fails].slow = 60_000; // (cut off)
        if (fails) k.elect(null, 1, fails);
      }
      if (fails === 0) {
        await sleep(elected);
        k.elect(1, 2, ...range(n - 1, 1));
      }
    };
    const sends = async (w: number, first: number) => {
      const p = c.producer(`s${first}`, `w${w}`);
      for (let i = 0; i < 40; i++) {
        await k.put(p);
        await sleep(10);
      }
      await p.sync();
      if (first === fails) return;
      assert.equal(p.home.at, first, "left a home that works");
      assert.ok(ns.every((x) => x.i === first || !x.sent.some((b) => b.startsWith(`w${w} `))), "sent twice");
    };
    await Promise.all([fault(), ...range(1 + r(5)).map((w) => sends(w, r(n)))]);
    // (50 to be late, 25 to be silent, a round more, and the election)
    within(Math.max(...[...k.flushed.keys()].map((b) => k.took(b))), 0, 150 + slow + elected);
    inOrder(ns);
  });
}

/** Each node was sent each producer's batches in their order, without a gap: a home come to is sent all that waits, then what follows. */
function inOrder(ns: Node[]): void {
  for (const x of ns) {
    const of = new Map<string, number[]>();
    for (const b of x.sent) {
      const [w, s] = b.split(" ");
      of.set(w, [...(of.get(w) ?? []), Number(s)]);
    }
    for (const [w, got] of of) assert.deepEqual(got, range(got.length, got[0]), `node ${x.i}, ${w}`);
  }
}

// Why: no number of moves is the last, and none loses an append or holds one up.
on(3, "model: every append is told once while the leader moves", async (k, ns) => {
  const c = await k.client({ rpcTimeoutMs: 300 });
  let over = false;
  const moves = async () => {
    for (let term = 2; !over; term++) {
      await sleep(150);
      const leader = term % 3;
      ns[leader].frozen = false;
      k.elect(leader, term, 0, 1, 2);
      ns[(leader + 2) % 3].frozen = true; // (the leader before)
    }
    for (const x of ns) x.frozen = false;
  };
  const moving = moves();
  await Promise.all(
    range(6).map(async (w) => {
      const p = c.producer(`s${w % 3}`, `w${w}`);
      for (let i = 0; i < 200; i++) {
        await k.put(p);
        await sleep(5);
      }
      await p.sync();
      assert.deepEqual([p.inFlight, p.home.out.size], [0, 0]);
    }),
  );
  over = true;
  await moving;
  assert.equal(k.stored.size, 1200);
  within(Math.max(...[...k.flushed.keys()].map((b) => k.took(b))), 0, 1000);
});
