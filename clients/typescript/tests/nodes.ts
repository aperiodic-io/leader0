// Nodes over TCP that follow a leader, freeze, die, are cut off and come back, on a clock of the
// test's own: time passes only while nothing is on its way, so no bound here depends on the machine.
import * as net from "node:net";
import { test } from "node:test";

import { Client, type ClientOptions, decodeBatch, type Producer } from "../src/index.ts";
import { K, PEER_PROTOCOL, frameHeader, ownerRequest } from "../src/wire.ts";
import { ack, reply } from "./fake.ts";

interface Timer {
  at: number;
  run: () => void;
}

/** Replaces the timers and the clocks while a body runs. */
class Clock {
  now = 1e6;
  readonly timers = new Set<Timer>();
  #events = 0;

  async run(body: () => Promise<void>): Promise<void> {
    const real = { setTimeout, clearTimeout, now: Date.now, perf: performance.now, emit: net.Socket.prototype.emit };
    const wait = (ms: number) => new Promise<void>((r) => real.setTimeout(r, ms));
    // (a clock read twice has moved, as a real one has)
    const now = () => (this.now += 1e-6);
    Object.assign(globalThis, {
      setTimeout: (f: (...a: unknown[]) => void, ms = 0, ...a: unknown[]) => {
        if (!(ms >= 0 && ms < 2 ** 31)) throw new Error(`a timer of ${ms} ms`); // (the runtime warns of it)
        const t = { at: this.now + ms, run: () => f(...a), unref: () => t, ref: () => t };
        this.timers.add(t);
        return t;
      },
      clearTimeout: (t: Timer) => this.timers.delete(t),
    });
    performance.now = now;
    Date.now = () => Math.floor(now());
    const clock = this;
    net.Socket.prototype.emit = function (this: net.Socket, ...a: Parameters<typeof real.emit>) {
      clock.#events++;
      return real.emit.apply(this, a);
    } as typeof real.emit;
    try {
      let done = false;
      let ended = Infinity;
      const sockets = () => process.getActiveResourcesInfo().filter((r) => r === "TCPSocketWrap").length;
      const before = sockets();
      const p = body().finally(() => (done = true));
      p.catch(() => {});
      for (let idle = 0; ; ) {
        // (what is on its way over loopback)
        const events = this.#events;
        for (let k = 0; k < 3; k++) await new Promise((r) => setImmediate(r));
        await wait(2);
        await new Promise((r) => setImmediate(r));
        if (this.#events !== events) continue;
        if (done) {
          // (what a closed client waits for is over soon: a dial, or the wait between two rounds)
          ended = Math.min(ended, this.now);
          if (!this.timers.size && sockets() <= before) break;
          if (this.now > ended + 3000 || ++idle > 1000) throw new Error(`work left running: ${this.timers.size} timers, ${sockets() - before} connections`);
        }
        const next = Math.min(...[...this.timers].map((t) => t.at));
        if (next === Infinity) {
          if (!done && ++idle > 5000) throw new Error("nothing is to be done, and the test is not over");
          continue;
        }
        idle = 0;
        this.now = Math.max(this.now, next);
        for (const t of [...this.timers].filter((t) => t.at <= next)) {
          if (this.timers.delete(t)) t.run();
          await new Promise((r) => setImmediate(r));
        }
      }
      await p;
    } finally {
      Object.assign(globalThis, { setTimeout: real.setTimeout, clearTimeout: real.clearTimeout });
      performance.now = real.perf;
      Date.now = real.now;
      net.Socket.prototype.emit = real.emit;
    }
  }
}

export const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

/** Whom a node says it follows: the leader's index (null: nobody), and its term. */
export type Follows = [number | null, number];

/** A node: what is wrong with it, and what it was sent. */
export class Node {
  readonly k: Nodes;
  readonly i: number;
  addr = "";
  port = 0;
  server!: net.Server;
  readonly socks = new Set<net.Socket>();
  /** whom it follows (undefined: it says nothing of a leader), or it refuses to say */
  follows: Follows | undefined = [0, 1];
  refuses = false;
  /** it knows the others by a second address of theirs */
  alias = false;
  /** it answers an append, or a hello, this much later (ms), an append with this status (or "error", "close", "short": an ack that does not read) */
  slow = 0;
  hello = 0;
  /** and a question of another kind than whom it follows; and the protocol its hello says it speaks */
  control = 0;
  protocol = PEER_PROTOCOL;
  /** it does not answer an owner */
  silent = false;
  says: number | "error" | "close" | "short" = 0;
  /** that to the next append only */
  saysOnce = false;
  /** the batches it was sent, `writer first-sequence` */
  sent: string[] = [];
  /** what its answers to appends said, once written */
  outcomes: unknown[] = [];
  asked = 0;
  /** what it does at the second append from now, given the first one's request id */
  last: ((id: number) => void) | undefined;
  #first = 0;
  readonly #timers = new Set<ReturnType<typeof setTimeout>>();
  #frozen = false;

  constructor(k: Nodes, i: number) {
    this.k = k;
    this.i = i;
  }

  /** It reads and answers nothing, and takes connections (its machine does). */
  set frozen(f: boolean) {
    this.#frozen = f;
    for (const s of this.socks) f ? s.pause() : s.resume();
  }

  async listen(): Promise<void> {
    this.server = net.createServer((s) => this.#serve(s));
    await new Promise<void>((r) => this.server.listen(this.port, "127.0.0.1", r));
    this.port = (this.server.address() as net.AddressInfo).port;
    this.addr = `tcp://127.0.0.1:${this.port}`;
  }

  /** Its connections close, and it refuses new ones until it listens again. */
  async kill(): Promise<void> {
    const closed = new Promise((r) => this.server.close(r));
    for (const s of this.socks) s.destroy();
    for (const t of this.#timers) clearTimeout(t);
    await closed;
  }

  #serve(s: net.Socket): void {
    this.socks.add(s);
    s.setNoDelay(true);
    s.on("close", () => this.socks.delete(s));
    s.on("error", () => {});
    let buf = Buffer.alloc(0);
    s.on("data", (c: Buffer) => {
      buf = Buffer.concat([buf, c]);
      while (buf.length >= 13) {
        const h = frameHeader(buf);
        if (buf.length < 13 + h.bodyLen) break;
        const body = new Uint8Array(buf.subarray(13, 13 + h.bodyLen));
        buf = buf.subarray(13 + h.bodyLen);
        this.#request(s, h.kind, h.id, body);
      }
    });
    if (this.#frozen) s.pause();
  }

  #request(s: net.Socket, kind: number, id: number, body: Uint8Array): void {
    const answer = (late: number, kind: number, body: Uint8Array | string, then = () => {}) => {
      const write = () => {
        if (s.destroyed) return;
        reply(s, kind, id, body);
        then();
      };
      if (late) this.#timers.add(setTimeout(write, late));
      else write();
    };
    if (kind === K.Hello) return answer(this.hello, K.Ack, Uint8Array.of(this.protocol, 0, 0, 0));
    if (kind === K.Control) {
      const q = JSON.parse(new TextDecoder().decode(body)) as { op: string; stream: string };
      if (q.op === "delete") return; // (it takes it, and does not say)
      if (q.op !== "nodes") return answer(this.control, K.ControlResp, '{"op":"ends","newest":[]}');
      this.asked++;
      if (this.refuses || !q.stream.startsWith("s")) return answer(0, K.Error, "no");
      return answer(0, K.ControlResp, JSON.stringify(this.names(q.stream)));
    }
    if (kind === K.Owner && this.silent) return;
    if (kind === K.Owner) return answer(0, K.Owner, ownerRequest('{"is":"claimed","len":0,"ckpt":null}'));
    const b = decodeBatch(body.subarray(1));
    const batch = `${b.writer} ${b.firstSeq}`;
    this.sent.push(batch);
    if (this.last) {
      if (this.#first) this.last(this.#first);
      this.#first = id;
    }
    const says = this.says;
    if (this.saysOnce) [this.says, this.saysOnce] = [0, false];
    if (says === "close") return void s.destroy();
    const what = says === "error" ? "no" : says === "short" ? Uint8Array.of(1) : ack(says);
    answer(this.slow, says === "error" ? K.Error : K.Ack, what, () => {
      this.outcomes.push(says);
      if ((says === 0 || says === 1) && !this.k.stored.has(batch)) this.k.stored.set(batch, performance.now());
    });
  }

  /** Where a stream is: on every node, node i of id 10 + i; that of "s1" node 1 first. */
  names(stream: string): { op: string; nodes: { id: number; domain: string; addr: string }[]; follows?: unknown } {
    const n = this.k.all.length;
    const nodes = this.k.all.map((_, m) => {
      const i = (Number(stream.slice(1)) + m) % n;
      const addr = i === this.i ? "" : this.k.all[i].addr;
      return { id: 10 + i, domain: "", addr: this.alias ? addr.replace("0.0.1", "0.0.2") : addr };
    });
    const f = this.follows;
    return { op: "nodes", nodes, ...(f && { follows: { leader: f[0] === null ? null : 10 + f[0], term: f[1] } }) };
  }
}

/** Nodes that all follow node 0 in term 1. */
export class Nodes {
  readonly all: Node[] = [];
  /** when a batch was flushed, and when first answered as stored */
  readonly flushed = new Map<string, number>();
  readonly stored = new Map<string, number>();
  readonly clients: Client[] = [];

  static async start(n: number): Promise<Nodes> {
    const k = new Nodes();
    for (let i = 0; i < n; i++) k.all.push(new Node(k, i));
    await Promise.all(k.all.map((x) => x.listen()));
    return k;
  }

  async stop(): Promise<void> {
    for (const c of this.clients) c.close();
    await Promise.all(this.all.map((x) => x.kill()));
  }

  /** Nodes `up` follow `leader` in `term`. */
  elect(leader: number | null, term: number, ...up: number[]): void {
    for (const i of up) this.all[i].follows = [leader, term];
  }

  get asked(): number {
    return this.all.reduce((n, x) => n + x.asked, 0);
  }

  /** A client of the first `of` nodes, connected to nodes `to` (none: to all it has). */
  async client(o: ClientOptions & { to?: number[]; of?: number } = {}): Promise<Client> {
    const c = Client.connect(this.all.slice(0, o.of).map((x) => x.addr), "tok", o);
    this.clients.push(c);
    const q = new TextEncoder().encode('{"op":"ends","stream":"s0"}');
    for (const i of o.to ?? c.nodes.keys()) await c.call(i, K.Control, q);
    return c;
  }

  /** Flushes a batch of one event at `p`: its name in `sent`. */
  async put(p: Producer, payload: string | Uint8Array = "x"): Promise<string> {
    const batch = `${p.writer} ${p.nextSeq}`;
    this.flushed.set(batch, performance.now());
    p.send(1n, "", payload);
    await p.flush();
    return batch;
  }

  /** How long (ms) the batch took to be stored, once all of `p`'s are. */
  async told(p: Producer, batch: string): Promise<number> {
    await p.sync();
    return this.took(batch);
  }

  took(batch: string): number {
    return this.stored.get(batch)! - this.flushed.get(batch)!;
  }
}

/** A test of `n` nodes, on its own clock. */
export function on(n: number, name: string, body: (k: Nodes, ns: Node[]) => Promise<void>): void {
  test(name, () =>
    new Clock().run(async () => {
      const k = await Nodes.start(n);
      try {
        await body(k, k.all);
      } finally {
        await k.stop();
      }
    }),
  );
}

/** Runs `body` on a clock of its own, with no nodes. */
export const clocked = (body: () => Promise<void>): Promise<void> => new Clock().run(body);
