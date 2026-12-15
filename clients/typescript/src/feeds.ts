// Live feeds, each on connections of its own: a Tail of one stream from a cursor (Go's Tail, the C
// client's l0_tail), and a Follow of a set of streams, a part on each stream's preferred node
// (Go's Follow, Rust's subscribe_many).

import type { Client } from "./client.ts";
import type { Conn, Frame } from "./conn.ts";
import { Cursor } from "./cursor.ts";
import { ClosedError, InvalidArgumentError, ProtocolError, RemoteError, TimeoutError } from "./errors.ts";
import { isObject, parseJson } from "./json.ts";
import { utf8 } from "./bytes.ts";
import { type Event, K, MAX_NAME, ctlSubscribe, ctlSubscribeMany, decodeBatch, takeBatches } from "./wire.ts";

const dec = new TextDecoder();

function checkName(s: string): void {
  const n = utf8(s).length;
  if (n === 0 || n > MAX_NAME) throw new InvalidArgumentError(`leader0: a stream name must be 1..255 bytes: ${JSON.stringify(s)}`);
}

/** Frames queued from a feed's connections, and what waits for the next. */
class Inbox<T> {
  readonly q: T[] = [];
  ended: Error | null = null;
  reported = false;
  #wake: (() => void) | null = null;

  push(x: T): void {
    this.q.push(x);
    this.#wake?.();
  }

  end(e: Error): void {
    this.ended ??= e;
    this.#wake?.();
  }

  /** Waits for a frame or the end, up to timeoutMs (< 0: for ever): false at the timeout. */
  wait(timeoutMs: number, conns: Conn[]): Promise<boolean> {
    if (this.q.length || this.ended) return Promise.resolve(true);
    for (const c of conns) c.hold(1);
    return new Promise<boolean>((resolve) => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      const done = (got: boolean): void => {
        clearTimeout(timer);
        this.#wake = null;
        for (const c of conns) c.hold(-1);
        resolve(got);
      };
      this.#wake = () => done(true);
      if (timeoutMs >= 0) timer = setTimeout(() => done(false), timeoutMs);
    });
  }

  /** The error that ended the feed, once; ClosedError after. */
  failure(): Error {
    if (this.reported) return new ClosedError("leader0: the feed has ended");
    this.reported = true;
    return this.ended!;
  }
}

/** A live feed of one stream from a cursor: open another from its cursor, on any node, and nothing is lost or given twice. */
export class Tail {
  readonly stream: string;
  readonly #conn: Conn;
  #cursor: Cursor;
  readonly #in = new Inbox<Frame>();

  private constructor(conn: Conn, stream: string, from: Cursor) {
    this.#conn = conn;
    this.stream = stream;
    this.#cursor = from;
    conn.feed(
      K.Subscribe,
      ctlSubscribe(stream, from),
      (f) => this.#in.push(f),
      (e) => this.#in.end(e),
    );
  }

  /** @internal Opens it on the stream's preferred node or the next that takes it. */
  static async open(c: Client, stream: string, from: Cursor): Promise<Tail> {
    checkName(stream);
    const first = c.preferred(stream);
    let last: unknown;
    for (let k = 0; k < c.size; k++) {
      const i = (first + k) % c.size;
      let conn: Conn;
      try {
        conn = await c.dial(i);
      } catch (e) {
        if (e instanceof ClosedError) throw e;
        last = e;
        continue;
      }
      const t = new Tail(conn, stream, from.clone());
      // (the node's confirmation: an empty push; anything else its refusal)
      if (!(await t.#in.wait(c.rpcTimeoutMs, [conn]))) {
        last = new TimeoutError(`leader0: ${c.addr(i)}: no answer in time to the tail of ${stream}`);
      } else {
        const f = t.#in.q.shift();
        if (f && f.kind === K.Push && f.body.length === 0) return t;
        last = f ? new RemoteError(`leader0: ${c.addr(i)} refused the tail of ${stream}: ${dec.decode(f.body)}`) : t.#in.ended;
      }
      conn.close();
    }
    throw last;
  }

  /** The position past every event given. */
  get cursor(): Cursor {
    return this.#cursor.clone();
  }

  /**
   * Waits up to timeoutMs (< 0: for ever) for events past the tail's cursor, and moves it past
   * them. TimeoutError: none yet (the tail is open still). Any other error ends the tail: open
   * another from its cursor.
   */
  async next(timeoutMs = -1): Promise<Event[]> {
    const until = timeoutMs < 0 ? Infinity : Date.now() + timeoutMs;
    for (;;) {
      const f = this.#in.q.shift();
      if (f) {
        if (f.kind !== K.Push) this.#end(new RemoteError(`leader0: the tail of ${this.stream} ended: ${dec.decode(f.body)}`));
        else {
          // (a push is one raw batch)
          const one = new Uint8Array(4 + f.body.length);
          new DataView(one.buffer).setUint32(0, f.body.length, true);
          one.set(f.body, 4);
          let got;
          try {
            got = takeBatches(one, false, this.#cursor);
          } catch (e) {
            this.#end(new ProtocolError(`leader0: a push of the tail of ${this.stream} does not read: ${(e as Error).message}`));
            continue;
          }
          this.#cursor = got.cursor;
          if (got.events.length) return got.events;
          continue;
        }
      }
      if (this.#in.ended) throw this.#in.failure();
      const left = until - Date.now();
      if (left <= 0 || !(await this.#in.wait(left === Infinity ? -1 : left, [this.#conn]))) {
        throw new TimeoutError(`leader0: no event of ${this.stream} yet`);
      }
    }
  }

  #end(e: Error): void {
    this.#in.end(e);
    this.#in.q.length = 0;
    this.#conn.close(e);
  }

  close(): void {
    this.#end(new ClosedError("leader0: the tail was closed"));
    this.#in.reported = true;
  }
}

/** A change's answer, in parts (one a node): the streams added, removed, and refused with why. */
export interface Changed {
  added: string[];
  removed: string[];
  refused: [string, string][];
}

/** What Follow.next gives: a batch of one stream's events, or a part of a change's answer. */
export type FollowItem = { events: Event[] } | { changed: Changed };

interface Part {
  node: number;
  conn: Conn;
  id: number;
}

/**
 * A live feed of a set of streams: a feed of each stream on its preferred node (or the next that
 * takes it), one connection a node, merged here. A feed is live and has no position: one opened
 * again starts from now. Events of one stream come in order; of two, in no order.
 */
export class Follow {
  readonly #c: Client;
  readonly #parts: Part[] = [];
  readonly #routes = new Map<string, number>();
  readonly #members = new Set<string>();
  readonly #in = new Inbox<Frame>();

  private constructor(c: Client) {
    this.#c = c;
  }

  /** @internal */
  static async open(c: Client, streams: readonly string[]): Promise<Follow> {
    streams.forEach(checkName);
    const f = new Follow(c);
    try {
      for (let node = 0; node < c.size; node++) {
        const mine = streams.filter((s) => c.preferred(s) === node);
        if (mine.length) await f.#part(node, mine);
      }
      if (f.#parts.length === 0) await f.#part(0, []); // (an empty set: one, a change fills it)
    } catch (e) {
      f.close();
      throw e;
    }
    return f;
  }

  /** Opens a part for node `node`'s streams `add` there, or on the next node that takes it. */
  async #part(node: number, add: readonly string[]): Promise<void> {
    const c = this.#c;
    let last: unknown;
    for (let k = 0; k < c.size; k++) {
      let conn: Conn;
      try {
        conn = await c.dial((node + k) % c.size);
      } catch (e) {
        if (e instanceof ClosedError) throw e;
        last = e;
        continue;
      }
      const id = conn.feed(
        K.SubscribeMany,
        ctlSubscribeMany(add, []),
        (fr) => this.#in.push(fr),
        (e) => this.#end(e),
      );
      this.#parts.push({ node, conn, id });
      for (const s of add) this.#routes.set(s, this.#parts.length - 1);
      return;
    }
    throw last;
  }

  /** Adds and removes streams (removes first, per node); next gives its answer's parts. */
  async change(add: readonly string[], remove: readonly string[]): Promise<void> {
    if (this.#in.ended) throw new ClosedError("leader0: the feed has ended"); // (a part opened now would outlive it)
    add.forEach(checkName);
    const c = this.#c;
    // per node: its streams' removes (any part answers one that is no member) and adds (a
    // stream's part, else its preferred node's)
    for (let node = 0; node < c.size; node++) {
      const at = (s: string, fallback: number): boolean => {
        const p = this.#routes.get(s);
        return p !== undefined ? this.#parts[p].node === node : fallback === node;
      };
      const r = remove.filter((s) => at(s, this.#parts[0].node));
      const a = add.filter((s) => at(s, c.preferred(s)));
      if (!a.length && !r.length) continue;
      const part = this.#parts.findIndex((p) => p.node === node);
      if (part < 0) {
        if (a.length) await this.#part(node, a);
        continue;
      }
      try {
        this.#parts[part].conn.send(K.SubscribeMany, this.#parts[part].id, ctlSubscribeMany(a, r));
      } catch (e) {
        this.#end(e as Error);
        throw e;
      }
      for (const s of a) this.#routes.set(s, part);
    }
  }

  /**
   * Waits up to timeoutMs (< 0: for ever) for the next batch of one stream's events or a part of
   * a change's answer. TimeoutError: neither yet. Any other error ends the feed: open another
   * with its members.
   */
  async next(timeoutMs = -1): Promise<FollowItem> {
    const until = timeoutMs < 0 ? Infinity : Date.now() + timeoutMs;
    for (;;) {
      const f = this.#in.q.shift();
      if (f) {
        const item = this.#take(f);
        if (item) return item;
        continue;
      }
      if (this.#in.ended) throw this.#in.failure();
      const left = until - Date.now();
      if (left <= 0 || !(await this.#in.wait(left === Infinity ? -1 : left, this.#parts.map((p) => p.conn)))) {
        throw new TimeoutError("leader0: nothing of the feed yet");
      }
    }
  }

  #take(f: Frame): FollowItem | undefined {
    if (f.kind === K.Push) {
      try {
        const b = decodeBatch(f.body);
        return b.events.length ? { events: b.events } : undefined;
      } catch (e) {
        this.#end(new ProtocolError(`leader0: a push of the feed does not read: ${(e as Error).message}`));
        return undefined;
      }
    }
    if (f.kind !== K.ControlResp) {
      this.#end(new RemoteError(`leader0: the feed ended: ${dec.decode(f.body)}`));
      return undefined;
    }
    let ch: Changed;
    try {
      const d = parseJson(f.body);
      const strings = (v: unknown): string[] => {
        if (v === undefined || v === null) return [];
        if (!Array.isArray(v) || !v.every((x) => typeof x === "string")) throw new ProtocolError("leader0: not strings");
        return v as string[];
      };
      if (!isObject(d)) throw new ProtocolError("leader0: no object");
      const refused = d.refused ?? [];
      if (!Array.isArray(refused) || !refused.every((p) => Array.isArray(p) && p.length === 2 && p.every((x) => typeof x === "string"))) {
        throw new ProtocolError("leader0: bad refusals");
      }
      ch = { added: strings(d.added), removed: strings(d.removed), refused: refused as [string, string][] };
    } catch {
      this.#end(new ProtocolError("leader0: a change's answer that does not read"));
      return undefined;
    }
    for (const s of ch.removed) this.#members.delete(s);
    for (const s of ch.added) this.#members.add(s);
    return { changed: ch };
  }

  /** The feed's set as its answers so far say, sorted. */
  members(): string[] {
    return [...this.#members].sort();
  }

  #end(e: Error): void {
    this.#in.end(e);
    this.#in.q.length = 0;
    for (const p of this.#parts) p.conn.close(e);
  }

  close(): void {
    this.#end(new ClosedError("leader0: the feed was closed"));
    this.#in.reported = true;
  }
}
