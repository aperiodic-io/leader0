// Model tests of the client's rules against references (fast-check; FC_SEED replays a run,
// FC_RUNS sets the runs): an append's attempts settle as the Pipeline model
// (crates/models/src/client.rs) says; and three state machines (fc.commands), each checked
// against a reference after every step under random steps and injected faults: the mesh's
// retry and failover (rules R1-R5), the producer's window (R9, R18), and the reader's cursor (R11,
// R12). The real side is the client against fake nodes in the process (tests/fake.ts).
import assert from "node:assert/strict";
import { after, test } from "node:test";

import fc from "fast-check";

import { newTries, settle } from "../src/client.ts";
import {
  Client,
  Codec,
  Cursor,
  type Event,
  NotSentError,
  OutcomeUnknownError,
  ProtocolError,
  type Producer,
  RefusedError,
  StillInFlightError,
  TimeoutError,
  decodeBatch,
  encodeBatch,
} from "../src/index.ts";
import { K } from "../src/wire.ts";
import { FakeNode, ack, batches, json, type Req } from "./fake.ts";

const runs = Number(process.env.FC_RUNS ?? 200);
const params = { numRuns: runs, seed: process.env.FC_SEED ? Number(process.env.FC_SEED) : undefined };

/** An attempt's answer, as the client sees it. */
type Answer = "ok" | "dup" | "conflict" | "rejected" | "unknown" | "lost" | "notsent" | "badack";
const frameOf = (a: Answer) =>
  a === "badack"
    ? { kind: K.Ack, body: Uint8Array.of(0) }
    : { kind: K.Ack, body: Uint8Array.of(0x80 | { ok: 0, dup: 1, conflict: 2, unknown: 3, rejected: 4 }[a as "ok"], 2, 0, 0, 0, 0, 0, 0) };

test("model: an append's attempts settle as the Pipeline model's `unsure` says", () => {
  // (an ack that does not read may have been of a batch stored)
  const doubt = (a: Answer) => a === "lost" || a === "unknown" || a === "badack";
  const answer = fc.constantFrom<Answer>("ok", "dup", "conflict", "rejected", "unknown", "lost", "notsent", "badack");
  fc.assert(
    fc.property(fc.array(answer, { minLength: 1, maxLength: 8 }), (as) => {
      const t = newTries();
      let out: ReturnType<typeof settle>;
      let k = 0;
      for (; k < as.length; k++) {
        t.attempt++;
        const a = as[k];
        out =
          a === "lost" ? settle(t, undefined, new TimeoutError("lost")) : a === "notsent" ? settle(t, undefined, new NotSentError("no")) : settle(t, frameOf(a), undefined);
        if (out !== undefined) break;
      }
      // the reference: the first answer that settles decides; a refusal after any attempt that
      // may have stored the batch (lost once sent, Unknown, or not read) is unknown
      const settles = as.findIndex((a) => ["ok", "dup", "conflict", "rejected"].includes(a));
      if (settles < 0) {
        assert.equal(out!, undefined);
        assert.equal(t.unknown, as.some(doubt));
        return;
      }
      assert.equal(k, settles);
      const unsure = as.slice(0, settles).some(doubt);
      const a = as[settles];
      if (a === "ok" || a === "dup") assert.equal(out!, null);
      else if (unsure) assert.ok(out! instanceof OutcomeUnknownError);
      else assert.ok(out! instanceof RefusedError && out.reason === (a === "conflict" ? "conflict" : "rejected"));
    }),
    params,
  );
});


// ---- the state machines ----

/** a state machine's runs: `n` by default (each run is real sockets), FC_RUNS when set */
const machine = (n: number) => ({
  numRuns: process.env.FC_RUNS ? Number(process.env.FC_RUNS) : n,
  seed: params.seed,
  endOnFailure: true,
  verbose: process.env.FC_VERBOSE ? 2 : 0,
});
const nodes: FakeNode[] = [];
const clients: Client[] = [];
after(async () => {
  for (const c of clients) c.close();
  await Promise.all(nodes.map((n) => n.stop()));
});
async function fakeNodes(n: number): Promise<FakeNode[]> {
  const ns = await Promise.all(Array.from({ length: n }, () => FakeNode.start()));
  nodes.push(...ns);
  return ns;
}

// ---- the mesh: an append's retry and failover over nodes that each answer one way ----

/** How a node answers every append, as the mesh sees it. */
type Way = "ok" | "dup" | "unknown" | "conflict" | "rejected" | "silent" | "close" | "down";
const ACK: Partial<Record<Way, number>> = { ok: 0, dup: 1, conflict: 2, unknown: 3, rejected: 4 };

interface MeshModel {
  ways: Way[];
  /** the node the client's requests go to first: the one that stored its last append */
  first: number;
}
interface MeshReal {
  c: Client;
  ns: FakeNode[];
  seq: bigint;
}

/**
 * The reference: the nodes from the one that stored the client's last append (`first`, which this
 * keeps), whatever the stream, round-robin; the first that settles decides.
 */
function meshOutcome(m: MeshModel): "stored" | "conflict" | "rejected" | "unknown" | "notsent" {
  const { ways } = m;
  let unsure = false;
  for (let k = 0; k < ways.length; k++) {
    const w = ways[(m.first + k) % ways.length];
    if (w === "ok" || w === "dup") {
      m.first = (m.first + k) % ways.length;
      return "stored";
    }
    if (w === "conflict" || w === "rejected") return unsure ? "unknown" : w;
    if (w !== "down") unsure = true; // (sent: it may have been stored)
  }
  return unsure ? "unknown" : "notsent";
}

class SetWay implements fc.AsyncCommand<MeshModel, MeshReal> {
  readonly node: number;
  readonly way: Way;
  constructor(node: number, way: Way) {
    this.node = node; this.way = way;
  }
  check = (m: Readonly<MeshModel>) => this.node < m.ways.length;
  async run(m: MeshModel, r: MeshReal): Promise<void> {
    m.ways[this.node] = this.way;
    const n = r.ns[this.node];
    // (down: its hello refused, its connections closed, as a node that cannot be dialled)
    n.token = this.way === "down" ? "nobody" : undefined;
    if (this.way === "down" || this.way === "close") {
      n.drop();
      // (the client sees the close before its next request: a request written on a connection
      // the node closed meanwhile was sent, as far as anyone can tell, and the reference would
      // have to say so)
      await new Promise((ok) => setTimeout(ok, 20));
    }
  }
  toString = () => `node ${this.node} ${this.way}`;
}

class MeshAppend implements fc.AsyncCommand<MeshModel, MeshReal> {
  readonly stream: string;
  constructor(stream: string) {
    this.stream = stream;
  }
  check = () => true;
  async run(m: MeshModel, r: MeshReal): Promise<void> {
    const seq = r.seq++;
    const before = r.ns.map((n) => n.of(K.Append).length);
    const from = m.first;
    const want = meshOutcome(m);
    const got = await r.c.append(this.stream, "w", 1n, seq, [{ timeUs: seq, payload: `e${seq}` }]).then(
      () => "stored",
      (e: unknown) =>
        e instanceof RefusedError ? e.reason : e instanceof OutcomeUnknownError ? "unknown" : e instanceof NotSentError ? "notsent" : String(e),
    );
    assert.equal(got, want, `ways ${m.ways.join(",")} from node ${from}`);
    assert.equal(r.c.first(), m.first, "the node the next request goes to first");
    // R1: every attempt carried the very same bytes
    const sent = r.ns.flatMap((n, i) => n.of(K.Append).slice(before[i]).map((x) => x.body.join()));
    assert.ok(sent.every((b) => b === sent[0]), "an attempt of other bytes");
    // R5: a node that could not be dialled was sent nothing
    m.ways.forEach((w, i) => w === "down" && assert.equal(r.ns[i].of(K.Append).length, before[i]));
  }
  toString = () => `append ${this.stream}`;
}

test("model: the mesh's retry and failover against a reference, nodes answering, silent, closing, down", async () => {
  const way = fc.constantFrom<Way>("ok", "dup", "unknown", "conflict", "rejected", "silent", "close", "down");
  await fc.assert(
    fc.asyncProperty(
      fc.integer({ min: 1, max: 3 }),
      fc.commands([fc.tuple(fc.nat(2), way).map(([n, w]) => new SetWay(n, w)), fc.constantFrom("a", "b", "c", "d").map((s) => new MeshAppend(s))], { maxCommands: 12 }),
      async (n, cmds) => {
        const ns = await fakeNodes(n);
        const ways: Way[] = ns.map(() => "ok");
        for (const [i, node] of ns.entries()) {
          node.handler = (q) => {
            const w = ways[i];
            if (w === "close") q.sock.destroy();
            return ACK[w] === undefined ? undefined : { kind: K.Ack, body: ack(ACK[w]!) };
          };
        }
        const c = Client.connect(ns.map((x) => x.addr), "tok", { rpcTimeoutMs: 40, appendDeadlineMs: 150 });
        clients.push(c);
        const m: MeshModel = { ways, first: 0 };
        await fc.asyncModelRun(() => ({ model: m, real: { c, ns, seq: 0n } }), cmds);
        c.close();
      },
    ),
    machine(150),
  );
});

// ---- the producer's window: batches flushed, each meeting a fate at its node ----

/** What a batch meets at its node: its first attempt's answer, then every retry's. */
type Fate = "ok" | "dup" | "unknown-then-ok" | "silent-then-ok" | "close-then-ok" | "conflict" | "rejected" | "unknown-then-conflict" | "unknown-then-rejected";

/** A batch's identity in the model: its epoch and first seq. */
const idOf = (epoch: bigint, first: bigint): string => `${epoch}/${first}`;

interface WinModel {
  next: bigint;
  /** the epoch the producer is in (the model's: the producer's own, read once a refusal ends one) */
  epoch: bigint;
  /** the batches flushed and not yet told, oldest first: (epoch/first seq, its fate) */
  out: { id: string; fate: Fate }[];
  /** the batches told stored, epoch/first seq */
  stored: string[];
}
interface WinReal {
  p: Producer;
  node: FakeNode;
  fates: Map<string, Fate>;
  /** the node takes appends and answers none */
  stalled: { on: boolean };
  /** the newest epoch of the writer the node names to Ends: one far ahead of the clock */
  ahead: bigint;
}

/**
 * The node stalls: a batch flushed then is unsettled at its deadline (StillInFlight, kept in
 * flight); one flushed behind it is not sent ahead of it; the node back, a sync settles both,
 * the kept one first, its very bytes.
 */
class Stall implements fc.AsyncCommand<WinModel, WinReal> {
  check = (m: Readonly<WinModel>) => m.out.length === 0;
  async run(m: WinModel, r: WinReal): Promise<void> {
    r.stalled.on = true;
    const sent = r.node.of(K.Append).length;
    r.p.send(1n, "", "kept");
    r.fates.set(idOf(m.epoch, m.next), "ok");
    await r.p.flush();
    const e = await r.p.sync().catch((x: unknown) => x);
    assert.ok(e instanceof StillInFlightError && e.mayBeStored, String(e));
    assert.equal(r.p.inFlight, 1);
    const attempts = r.node.of(K.Append).length;
    r.p.send(1n, "", "behind");
    r.fates.set(idOf(m.epoch, m.next + 1n), "ok");
    await r.p.flush();
    await new Promise((ok) => setTimeout(ok, 30));
    // (the one behind is not sent ahead of the one kept)
    assert.equal(r.node.of(K.Append).length, attempts);
    assert.ok(attempts > sent);
    r.stalled.on = false;
    m.out.push({ id: idOf(m.epoch, m.next), fate: "ok" }, { id: idOf(m.epoch, m.next + 1n), fate: "ok" });
    m.next += 2n;
  }
  toString = () => "stall";
}

class Flush implements fc.AsyncCommand<WinModel, WinReal> {
  readonly events: number;
  readonly fate: Fate;
  constructor(events: number, fate: Fate) {
    this.events = events; this.fate = fate;
  }
  check = () => true;
  async run(m: WinModel, r: WinReal): Promise<void> {
    for (let i = 0; i < this.events; i++) r.p.send(BigInt(i), "", `e${m.next + BigInt(i)}`);
    r.fates.set(idOf(m.epoch, m.next), this.fate);
    await r.p.flush();
    // (the client sees the close before its next flush: a batch written on a connection the node
    // closed meanwhile was sent, as far as anyone can tell, and the reference would have to say so;
    // a producer asks where its stream is once, so no question of its own waits for it)
    if (this.fate === "close-then-ok") await new Promise((ok) => setTimeout(ok, 20));
    assert.equal(r.p.epoch, m.epoch);
    m.out.push({ id: idOf(m.epoch, m.next), fate: this.fate });
    m.next += BigInt(this.events);
    assert.equal(r.p.nextSeq, m.next);
    assert.equal(r.p.inFlight, m.out.length);
  }
  toString = () => `flush ${this.events} ${this.fate}`;
}

class Sync implements fc.AsyncCommand<WinModel, WinReal> {
  check = () => true;
  async run(m: WinModel, r: WinReal): Promise<void> {
    // the reference: oldest first; the first refusal ends the epoch, every later batch told so,
    // and the producer goes on in a new one from 0: past the newest epoch of its writer the node
    // names if the node's fence refused it (Rejected: R18), else above its own
    let want = "ok";
    let fenced = false;
    for (const b of m.out) {
      if (b.fate === "conflict" || b.fate === "rejected") want = "refused";
      else if (b.fate === "unknown-then-conflict" || b.fate === "unknown-then-rejected") want = "unknown";
      else m.stored.push(b.id);
      fenced = b.fate === "rejected" || b.fate === "unknown-then-rejected";
      if (want !== "ok") break;
    }
    const got = await r.p.sync().then(
      () => "ok",
      (e: unknown) => (e instanceof RefusedError ? "refused" : e instanceof OutcomeUnknownError ? "unknown" : String(e)),
    );
    assert.equal(got, want);
    m.out = [];
    assert.equal(r.p.inFlight, 0);
    if (want !== "ok") {
      assert.ok(r.p.epoch > m.epoch, `${r.p.epoch} after ${m.epoch}`);
      // (past the clock the node's newest was, or the producer's own: one more than it)
      if (m.epoch >= r.ahead) assert.equal(r.p.epoch, m.epoch + 1n);
      else if (fenced) assert.equal(r.p.epoch, r.ahead + 1n);
      else assert.ok(r.p.epoch < r.ahead, `${r.p.epoch}: the clock's`);
      m.epoch = r.p.epoch;
      m.next = 0n;
    }
    assert.equal(r.p.epoch, m.epoch);
    assert.equal(r.p.nextSeq, m.next);
    // what the node stored is what was told stored, and in the order flushed
    assert.deepEqual(
      r.node.of(K.Append)
        .map((q) => decodeBatch(q.body.subarray(1)))
        .map((b) => idOf(b.epoch, b.firstSeq))
        .filter((id) => ["ok", "dup", "unknown-then-ok", "silent-then-ok", "close-then-ok"].includes(r.fates.get(id)!))
        .filter((x, i, a) => a.indexOf(x) === i)
        .filter((x) => m.stored.includes(x)),
      m.stored,
    );
  }
  toString = () => "sync";
}

test("model: the producer's window against a reference, each batch meeting a fate at its node", async () => {
  const fate = fc.constantFrom<Fate>("ok", "dup", "unknown-then-ok", "silent-then-ok", "close-then-ok", "conflict", "rejected", "unknown-then-conflict", "unknown-then-rejected");
  await fc.assert(
    fc.asyncProperty(
      fc.commands([fc.tuple(fc.integer({ min: 1, max: 3 }), fate).map(([n, f]) => new Flush(n, f)), fc.constant(new Sync()), fc.constant(new Stall())], {
        maxCommands: 15,
      }),
      async (cmds) => {
        const [node] = await fakeNodes(1);
        const fates = new Map<string, Fate>();
        const tries = new Map<string, number>();
        const stalled = { on: false };
        const ahead = BigInt(Date.now()) * 1_000_000n + 3_600_000_000_000n;
        node.handler = (q: Req) => {
          if (q.json?.op === "ends") return json({ op: "ends", ends: [], newest: [["w", ahead], ["v", ahead * 2n]] });
          if (q.kind === K.Control) return json({ op: "nodes", nodes: [] });
          if (stalled.on) return;
          const b = decodeBatch(q.body.subarray(1));
          const id = idOf(b.epoch, b.firstSeq);
          const k = (tries.get(id) ?? 0) + 1;
          tries.set(id, k);
          const f = fates.get(id)!;
          if (k === 1 && f === "silent-then-ok") return;
          if (k === 1 && f === "close-then-ok") {
            q.sock.destroy();
            return;
          }
          const status = { ok: 0, dup: 1, conflict: 2, rejected: 4 }[f as "ok"] ?? (k === 1 ? 3 : f === "unknown-then-conflict" ? 2 : f === "unknown-then-rejected" ? 4 : 0);
          return { kind: K.Ack, body: ack(status) };
        };
        const c = Client.connect([node.addr], "tok", { rpcTimeoutMs: 40, appendDeadlineMs: 200 });
        clients.push(c);
        const p = c.producer("s", "w", { codec: Codec.None });
        await fc.asyncModelRun(() => ({ model: { next: 0n, epoch: p.epoch, out: [], stored: [] }, real: { p, node, fates, stalled, ahead } }), [...cmds, new Sync()]);
        c.close();
      },
    ),
    machine(60),
  );
});

// ---- the reader's cursor: polls over nodes that hold a stream's batches, one behind, faults ----

type Fault = "silent" | "garbage";

interface ReadModel {
  /** every batch appended, in order: (writer, first seq, count) */
  log: { w: string; first: bigint; n: number }[];
  /** how many of the log the lagging node holds */
  lag: number;
  /** each event delivered, "w:seq" */
  got: string[];
  /** the nodes that fail, and how */
  faults: Map<number, Fault>;
  /** the lagging node: the first the client asks, read first */
  lagging: number;
}
interface ReadReal {
  r: ReturnType<Client["consumerAt"]>;
}

const eventsOf = (bs: ReadModel["log"]): string[] =>
  bs.flatMap((b) => Array.from({ length: b.n }, (_, i) => `${b.w}:${b.first + BigInt(i)}`));

class Put implements fc.AsyncCommand<ReadModel, ReadReal> {
  readonly w: string;
  readonly n: number;
  readonly lagging: boolean;
  constructor(w: string, n: number, lagging: boolean) {
    this.w = w;
    this.n = n;
    this.lagging = lagging;
  }
  check = () => true;
  async run(m: ReadModel): Promise<void> {
    const first = BigInt(m.log.filter((b) => b.w === this.w).reduce((k, b) => k + b.n, 0));
    m.log.push({ w: this.w, first, n: this.n });
    if (!this.lagging) m.lag = m.log.length;
  }
  toString = () => `put ${this.w} ${this.n}${this.lagging ? " (the node read first behind)" : ""}`;
}

class Fail implements fc.AsyncCommand<ReadModel, ReadReal> {
  readonly node: number;
  readonly fault: Fault | undefined;
  constructor(node: number, fault: Fault | undefined) {
    this.node = node;
    this.fault = fault;
  }
  check = () => true;
  async run(m: ReadModel): Promise<void> {
    if (this.fault) m.faults.set(this.node, this.fault);
    else m.faults.delete(this.node);
  }
  toString = () => `node ${this.node} ${this.fault ?? "answers"}`;
}

class Poll implements fc.AsyncCommand<ReadModel, ReadReal> {
  check = () => true;
  async run(m: ReadModel, r: ReadReal): Promise<void> {
    const before = r.r.cursor;
    let ev: Event[];
    try {
      ev = await r.r.poll(1);
    } catch (e) {
      // a node failed it: refused, and the cursor not moved (R12)
      const kinds = [...m.faults.values()];
      assert.ok(
        (e instanceof ProtocolError && kinds.includes("garbage")) || (e instanceof TimeoutError && kinds.includes("silent")),
        `${String(e)} with faults ${[...m.faults]}`,
      );
      assert.deepEqual(r.r.cursor.entries(), before.entries());
      return;
    }
    for (const e of ev) m.got.push(`${e.writer}:${e.seq}`);
    // never an event twice; each log's in order from 0, without a gap
    assert.equal(new Set(m.got).size, m.got.length, "an event read twice");
    for (const w of ["a", "b"]) {
      const seqs = m.got.filter((g) => g.startsWith(`${w}:`)).map((g) => Number(g.slice(2)));
      assert.deepEqual(seqs, seqs.map((_, i) => i), `log ${w} out of order`);
    }
    // R11: empty only when 2 of the 3 nodes answered, and nothing any of them holds is unread
    if (ev.length === 0) {
      const answering = [0, 1, 2].filter((i) => !m.faults.has(i));
      assert.ok(answering.length >= 2, `an empty poll with ${answering.length} nodes answering`);
      const held = new Set(answering.flatMap((i) => eventsOf(i === m.lagging ? m.log.slice(0, m.lag) : m.log)));
      assert.deepEqual([...held].filter((x) => !m.got.includes(x)), [], "an empty poll before caught up");
    }
  }
  toString = () => "poll";
}

test("model: the reader's cursor against a reference, the node read first behind, nodes silent or answering garbage", async () => {
  await fc.assert(
    fc.asyncProperty(
      fc.commands(
        [
          fc.tuple(fc.constantFrom("a", "b"), fc.integer({ min: 1, max: 3 }), fc.boolean()).map(([w, n, l]) => new Put(w, n, l)),
          fc.constant(new Poll()),
          fc.tuple(fc.nat(2), fc.constantFrom<Fault | undefined>("silent", "garbage", undefined, undefined)).map(([n, f]) => new Fail(n, f)),
        ],
        { maxCommands: 20 },
      ),
      async (cmds) => {
        const ns = await fakeNodes(3);
        const c = Client.connect(ns.map((x) => x.addr), "tok", { rpcTimeoutMs: 50 });
        clients.push(c);
        const m: ReadModel = { log: [], lag: 0, got: [], faults: new Map(), lagging: c.first() };
        for (const [i, node] of ns.entries()) {
          node.handler = (q: Req) => {
            if (q.json?.op === "nodes") return json({ op: "nodes", nodes: ns.map((x, k) => ({ id: k, domain: "", addr: x.addr })) });
            const f = m.faults.get(i);
            if (f === "silent") return;
            if (f === "garbage") return { kind: K.Batches, body: Uint8Array.of(9, 0, 0, 0, 1, 2) };
            const cur = new Map((q.json?.cursor as [string, number, number][]).map(([w, , s]) => [w, BigInt(s)]));
            // (each answer at most one batch past the cursor)
            const held = i === m.lagging ? m.log.slice(0, m.lag) : m.log;
            const one = held.filter((b) => b.first + BigInt(b.n) > (cur.get(b.w) ?? 0n)).slice(0, 1);
            return {
              kind: K.Batches,
              body: batches(...one.map((b) => encodeBatch("s", b.w, 1n, b.first, Array.from({ length: b.n }, (_, k) => ({ timeUs: 1n, payload: `${b.w}${b.first + BigInt(k)}` }))))),
            };
          };
        }
        const r = c.consumerAt("s", new Cursor());
        const heal = [0, 1, 2].map((i) => new Fail(i, undefined));
        await fc.asyncModelRun(() => ({ model: m, real: { r } }), [...cmds, ...heal, new Poll(), new Poll()]);
        c.close();
      },
    ),
    machine(100),
  );
});
