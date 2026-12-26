// The client moves its appends off a node that stops answering, to the leader another names
// (clients/ARCHITECTURE.md, R21; the Follow model, crates/models/src/follow.rs).
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import * as net from "node:net";
import { after, test } from "node:test";

import { Outgoing, newTries, settle } from "../src/client.ts";
import { AGAIN, ANSWERS, Asking, SELDOM, type Said, followsOf, streamOf } from "../src/follow.ts";
import { Client, OutcomeUnknownError, RefusedError, TimeoutError, decodeBatch, encodeBatch } from "../src/index.ts";
import { parseJson } from "../src/json.ts";
import { K, encodeAppendMany } from "../src/wire.ts";
import { xxh3_64 } from "../src/xxh3.ts";
import { FakeNode, ack, type Req } from "./fake.ts";

const nodes: FakeNode[] = [];
const clients: Client[] = [];
after(async () => {
  for (const c of clients) c.close();
  await Promise.all(nodes.map((n) => n.stop()));
});

const EV = [{ timeUs: 1n, payload: "x" }];
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const said = (leader: number | null, term: number): Said => ({ leader, term: BigInt(term) });

/** The same numbers each run (mulberry32). */
function rng(seed: number): (n: number) => number {
  return (n) => {
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return Math.floor((((t ^ (t >>> 14)) >>> 0) / 2 ** 32) * n);
  };
}

// Why: which moves are safe is the model's to say, and every SDK takes the same steps: whom it
// asks and when, and when it moves, on the shared runs.
test("model: asking takes the steps every SDK takes", () => {
  interface Step { at: number; late?: number; ask?: number[]; said?: [number, ...(number | null)[]]; to?: number; wake?: number; leaderless?: true }
  const runs = JSON.parse(readFileSync(new URL("../../conformance/follow.json", import.meta.url), "utf8")) as { name: string; nodes: number; home: number; steps: Step[] }[];
  assert.ok(runs.length > 0);
  for (const r of runs) {
    const a = new Asking(r.nodes, r.home);
    for (const s of r.steps) {
      const name = `${r.name}: ${JSON.stringify(s)}`;
      if (s.late !== undefined) assert.deepEqual(a.next(s.at, s.late), s.ask, name);
      if (s.said) a.said(s.said[0], s.said.length > 1, s.said.length === 3 ? said(s.said[1]!, s.said[2]!) : undefined);
      assert.equal(a.to(s.at), s.to, name);
      if (s.wake !== undefined) assert.equal(a.wake(s.at), s.wake, name);
      assert.equal(a.leaderless, s.leaderless ?? false, name);
    }
  }
});

// Why: for any answers in any order, a home that answered in time that it follows a leader as new
// is never left (Once), a move is to a leader another named in this round, and the rounds come no
// faster than AGAIN and no slower than SELDOM.
test("props: asking keeps the model's rules", () => {
  const r = rng(21);
  for (let run = 0; run < 1000; run++) {
    const n = 2 + r(4);
    const home = r(n);
    const a = new Asking(n, home);
    const others = new Set<number>();
    let now = 0;
    for (let round = 0; round < 20; round++) {
      const ask = a.next(now, 0);
      const other = ask.at(-1)!;
      assert.ok(other !== home && ask.length <= 2);
      others.add(other);
      assert.ok(a.round - now >= AGAIN && a.round - now <= SELDOM);
      const named = new Map<number, bigint>();
      while (now < a.round) {
        const i = ask[r(ask.length)];
        const ok = r(4) > 0;
        const k = r(n + 2);
        const s = k === n ? undefined : said(k > n ? null : k, r(3));
        if (r(2) === 0 && (i !== home || a.out)) {
          a.said(i, ok, s);
          if (i !== home && ok && s && s.leader !== null && s.term >= (named.get(s.leader) ?? 0n)) named.set(s.leader, s.term);
        }
        const to = a.to(now);
        if (to !== undefined) {
          assert.ok(to !== home && named.has(to));
          if (a.asked === undefined && a.at && a.at.leader !== null) assert.ok(a.at.term < named.get(to)!);
          assert.ok(a.asked === undefined || now >= a.asked + ANSWERS);
        }
        const wake = a.wake(now);
        assert.ok(wake > now && wake <= a.round);
        now = Math.min(wake, now + 1 + r(20));
      }
    }
    assert.equal(others.size, n - 1);
  }
});

// Why: a batch is stored if either node says so, and refused only if no attempt may have stored it
// (client/MC_hedge).
test("props: an append on its way to two nodes has one outcome", async () => {
  const r = rng(5);
  for (let run = 0; run < 2000; run++) {
    const o = new Outgoing(K.Append, new Uint8Array());
    assert.deepEqual([o.sent(0), o.sent(1), o.sent(1)], [true, true, false]);
    const told: string[] = [];
    for (const i of r(2) ? [0, 1] : [1, 0]) {
      const how = (["stored", "refused", "unknown", "silent"] as const)[r(4)];
      if (!o.done) told.push(how);
      if (how === "silent") o.take(i, undefined, new TimeoutError("no answer"));
      else o.take(i, { kind: K.Ack, body: ack({ stored: 0, refused: 2, unknown: 3 }[how]) });
    }
    const [a] = await o.answer;
    const t = { ...newTries(), unknown: a.doubt };
    const out = settle(t, a.f, a.err);
    if (told.includes("stored")) assert.equal(out, null);
    else if (told.join() === "refused,refused") assert.ok(out instanceof RefusedError);
    else if (told.includes("refused") && told.length === 2) assert.ok(out instanceof OutcomeUnknownError);
    else assert.ok(out === undefined && t.unknown);
  }
});

// Why: a frame's batches settle each on its own: one stored at the home is stored, though the
// leader it moved to does not know of it.
test("model: a frame moved has an answer for each batch", async () => {
  const many = (...of: number[]) => ({ kind: K.Ack, body: Uint8Array.from(of.flatMap((s) => [...ack(s)])) });
  const o = new Outgoing(K.AppendMany, new Uint8Array(), 3);
  o.sent(0);
  o.sent(1);
  o.take(0, many(0, 3, 2));
  assert.equal(o.done, false); // (a refusal waits for the other)
  o.take(1, many(3, 0, 2));
  const got = await o.answer;
  assert.deepEqual(got.map((a) => [a.node, a.f!.body[0] & 0x7f, a.doubt]), [[0, 0, true], [1, 0, true], [1, 2, false]]);
  const short = new Outgoing(K.AppendMany, new Uint8Array(), 2);
  short.sent(0);
  short.take(0, many(0)); // (an ack short)
  assert.ok((await short.answer).every((a) => a.err !== undefined));
});

// Why: whatever a node answers, it is read as a node the client has, nobody, or nothing.
test("props: whom a node follows is read as a node of the client's", () => {
  const addrs = ["tcp://a:1", "tcp://b:1"];
  const ns = '[{"id":7,"addr":""},{"id":8,"addr":"tcp://b:1"},{"id":9,"addr":"tcp://c:1"},3,{"id":6}]';
  const read = (f: string) => followsOf(0, addrs, parseJson(new TextEncoder().encode(`{"op":"nodes","nodes":${ns}${f}}`)));
  for (const [f, want] of [
    [',"follows":{"leader":8,"term":3}', said(1, 3)],
    [',"follows":{"leader":7,"term":4}', said(0, 4)],
    [',"follows":{"leader":9,"term":3}', said(null, 3)],
    [',"follows":{"leader":6,"term":3}', said(null, 3)],
    [',"follows":{"leader":5,"term":3}', said(null, 3)],
    [',"follows":{"leader":null,"term":18446744073709551615}', { leader: null, term: 2n ** 64n - 1n }],
    [',"follows":{"leader":8,"term":-1}', undefined],
    [',"follows":{"leader":8}', undefined],
    [',"follows":null', undefined],
    ["", undefined],
  ] as const) {
    assert.deepEqual(read(f), want, f);
  }
  assert.equal(followsOf(0, addrs, []), undefined);
  const b = Uint8Array.of(2, ...encodeBatch("a/b", "w", 1n, 0n, EV));
  assert.equal(streamOf(K.Append, b), "a/b");
  assert.equal(streamOf(K.AppendMany, encodeAppendMany([b])), "a/b");
  assert.equal(streamOf(K.Append, b.subarray(0, 5)), "");
});

function parts(body: Uint8Array): Uint8Array[] {
  const out: Uint8Array[] = [];
  const v = new DataView(body.buffer, body.byteOffset);
  for (let at = 0; at < body.length; ) {
    const n = v.getUint32(at, true);
    out.push(body.subarray(at + 4, at + 4 + n));
    at += 4 + n;
  }
  return out;
}

/** Nodes that say whom they follow: follows[i] is node i's answer (undefined: it leaves the field out); a frozen one answers nothing, a slow one its questions and no append. */
class Electing {
  readonly follows: (Said | undefined)[];
  readonly frozen = new Set<number>();
  readonly slow = new Set<number>();
  readonly ns: FakeNode[] = [];
  c!: Client;

  constructor(n: number, says: Said | undefined) {
    this.follows = new Array(n).fill(says);
  }

  static async start(n: number, says: Said | undefined, rpcTimeoutMs = 1500): Promise<Electing> {
    const e = new Electing(n, says);
    for (let i = 0; i < n; i++) e.ns.push(await FakeNode.start((r) => e.#answer(i, r)));
    nodes.push(...e.ns);
    e.c = Client.connect(e.ns.map((x) => x.addr), "tok", { rpcTimeoutMs, appendDeadlineMs: 5000 });
    clients.push(e.c);
    // (a connection to each, as a client that has run a while has)
    for (let i = 0; i < n; i++) await e.c.call(i, K.Control, new TextEncoder().encode('{"op":"floor","stream":"warm"}'));
    for (const x of e.ns) x.seen.length = 0;
    return e;
  }

  #answer(i: number, r: Req): { kind: number; body: Uint8Array | string } | undefined {
    if (this.frozen.has(i) || (this.slow.has(i) && r.kind !== K.Control)) return undefined;
    if (r.kind === K.Control) {
      const its = this.ns.map((x, k) => ({ id: 10 + k, domain: "", addr: k === i ? "" : x.addr }));
      const s = this.follows[i];
      const follows = s && { leader: s.leader === null ? null : 10 + s.leader, term: Number(s.term) };
      return { kind: K.ControlResp, body: JSON.stringify({ op: "nodes", nodes: its, follows }) };
    }
    const n = r.kind === K.AppendMany ? parts(r.body).length : 1;
    return { kind: K.Ack, body: Uint8Array.from(Array.from({ length: n }, () => [...ack(0)]).flat()) };
  }

  /** A stream whose home is node 0. */
  get stream(): string {
    return "abcdefghijkl".split("").find((s) => this.c.preferred(s) === 0)!;
  }

  asked(): number[] {
    return this.ns.map((n) => n.of(K.Control).length);
  }

  /** The batches node i was sent, in their order: writer and first sequence. */
  appends(i: number): string[] {
    return this.ns[i].seen
      .flatMap((r) => (r.kind === K.Append ? [r.body] : r.kind === K.AppendMany ? parts(r.body) : []))
      .map((b) => decodeBatch(b.subarray(1)))
      .map((b) => `${b.writer} ${b.firstSeq}`);
  }

  /** Node 0 freezes, and the others follow node 1. */
  elect(): void {
    this.frozen.add(0);
    this.follows.fill(said(1, 2), 1);
  }

  append(seq: number): Promise<void> {
    return this.c.append(this.stream, "w", 1n, BigInt(seq), EV);
  }
}

const range = (n: number, from = 0) => Array.from({ length: n }, (_, k) => from + k);

// Why: a home that freezes used to hold every append of every writer for the client's timeout,
// though another node leads by then. They move together, in their order, with a question or two to
// each node, and those after go to the new home at once.
test("model: what a frozen home left unanswered moves in its order", async () => {
  const e = await Electing.start(3, said(0, 1));
  e.elect();
  let began = performance.now();
  const many = range(3, 30).map((k) => ({ stream: e.stream, writer: "w", epoch: 1n, firstSeq: BigInt(k), events: EV }));
  const first = range(30).map((k) => e.append(k));
  assert.deepEqual(await e.c.appendMany(many), [null, null, null]);
  await Promise.all(first);
  assert.ok(performance.now() - began < 800);
  began = performance.now();
  await e.append(33);
  assert.ok(performance.now() - began < 45);
  const want = range(34).map((k) => `w ${k}`);
  assert.deepEqual(e.appends(1), want);
  assert.deepEqual(e.appends(0), want.slice(0, 33));
  assert.deepEqual(e.appends(2), []);
  const [a, b, c] = e.asked();
  assert.ok(a <= 3 && b + c <= 3, `${e.asked()}`);
});

// Why: a producer's batches out at once must not wait out the timeout either, and those it
// flushes after go to the leader behind them.
test("model: a producer's batches move too, in their order", async () => {
  const e = await Electing.start(3, said(0, 1));
  const enc = new TextEncoder();
  const writer = "abcdefghijkl".split("").find((w) => xxh3_64(enc.encode(`${e.stream}\0${w}`)) % 3n === 0n)!;
  const p = e.c.producer(e.stream, writer);
  const put = async () => {
    p.send(1n, "", "x");
    await p.flush();
  };
  await put();
  await p.sync();
  assert.deepEqual(e.appends(0), [`${writer} 0`]);
  e.elect();
  let began = performance.now();
  for (let i = 0; i < 10; i++) await put();
  await sleep(120);
  e.frozen.clear(); // (it speaks again: the producer stays with what moved)
  for (let i = 0; i < 3; i++) await put();
  await p.sync();
  assert.ok(performance.now() - began < 800);
  began = performance.now();
  for (let i = 0; i < 3; i++) {
    await put();
    await p.sync();
  }
  assert.ok(performance.now() - began < 135);
  assert.deepEqual(e.appends(1), range(16, 1).map((k) => `${writer} ${k}`));
  assert.deepEqual(e.appends(2), []);
});

// Why: a slow leader still answers whom it follows: its appends are not sent twice, or a cluster
// under load would be given more of it. The others are behind, and name another.
test("model: a slow leader that answers keeps its appends", async () => {
  const e = await Electing.start(3, said(0, 2), 500);
  e.follows.fill(said(2, 1), 1);
  e.slow.add(0);
  const p = e.append(0);
  await sleep(400);
  assert.deepEqual([0, 1, 2].map((i) => e.appends(i).length), [1, 0, 0]);
  const [a, b, c] = e.asked();
  assert.ok(a >= 2 && b > 0 && c > 0, `${e.asked()}`);
  await p;
});

// Why: a cluster whose nodes name no leader is used as before: no append moves, however long its
// node is silent, and it is asked once, not with every append.
test("model: a cluster that names no leader is asked once, and its appends stay", async () => {
  const e = await Electing.start(3, undefined, 400);
  e.frozen.add(0);
  const began = performance.now();
  await Promise.all([e.append(0), e.append(1)]);
  assert.ok(performance.now() - began >= 390);
  assert.deepEqual(e.asked(), [1, 1, 0]);
  e.frozen.add(1);
  await e.append(2);
  assert.deepEqual(e.asked(), [1, 1, 0]);
});

// Why: a node behind names the frozen node still, and would send every append back to it: it is no
// home until it has said something since (rule heard).
test("model: a node left silent is no home until it speaks", async () => {
  const e = await Electing.start(3, said(0, 1));
  e.elect();
  await e.append(0);
  assert.equal(e.c.from(0), 1);
  // (the new home freezes, and the third names the old one, silent yet)
  e.frozen.add(1);
  e.follows[2] = said(0, 3);
  const p = e.append(1);
  await sleep(300);
  assert.equal(e.c.from(0), 1);
  // (one sent to it all the same goes where the others went)
  const at = e.appends(0).length;
  void e.c.send(0, K.Append, Uint8Array.of(2, ...encodeBatch(e.stream, "v", 1n, 0n, EV)));
  await sleep(20);
  assert.equal(e.appends(0).length, at);
  e.frozen.delete(0);
  await e.c.call(0, K.Control, new TextEncoder().encode('{"op":"nodes","stream":"s"}'));
  await p;
  assert.equal(e.c.from(1), 0);
  assert.equal(e.c.from(0), 0);
});

// Why: a node that is frozen before the client's first append takes its connection and never says
// hello: the append that waits for it moves as one that was sent does.
test("model: a home never reached is left too", async () => {
  const socks: net.Socket[] = [];
  const hung = net.createServer((s) => socks.push(s));
  hung.unref();
  await new Promise<void>((r) => hung.listen(0, "127.0.0.1", r));
  const e = await Electing.start(3, said(1, 2));
  const c = Client.connect([`tcp://127.0.0.1:${(hung.address() as net.AddressInfo).port}`, e.ns[1].addr, e.ns[2].addr], "tok");
  clients.push(c);
  const began = performance.now();
  await c.append(e.stream, "w", 1n, 0n, EV);
  assert.ok(performance.now() - began < 800);
  assert.deepEqual(e.appends(1), ["w 0"]);
  c.close();
  for (const s of socks) s.destroy();
  hung.close();
});
