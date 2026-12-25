// A reader of one stream (Go's Consumer, the C client's l0_consumer): from a cursor valid on every
// node, from the stream's nodes, the one read last first; an empty poll is the end only when
// enough of them say so (EndCoversAcked).

import { type Client, needOf, type Quorum } from "./client.ts";
import { Cursor } from "./cursor.ts";
import { ClosedError, InvalidArgumentError, Leader0Error, ProtocolError, TransportError } from "./errors.ts";
import { asU64, isObject, parseJson } from "./json.ts";
import { type Event, K, MAX_CURSOR_LOGS, MAX_NAME, type StartAnswer, ctlCursorAt, ctlReadCursor, ctlStream, cursorFromJson, startAt, takeBatches } from "./wire.ts";

/** Where a new consumer starts. */
export type Start =
  | { kind: "beginning" }
  | { kind: "end" }
  | { kind: "time"; timeMs: bigint }
  | { kind: "committed"; or: Start };

export const Start = {
  beginning: (): Start => ({ kind: "beginning" }),
  end: (): Start => ({ kind: "end" }),
  /** The first batch logged at or after timeMs (ms since the epoch). */
  atTime: (timeMs: bigint | number): Start => ({ kind: "time", timeMs: BigInt(timeMs) }),
  /** The group's committed position, or `or` if it has none. */
  committed: (or: Start): Start => ({ kind: "committed", or }),
};

/** How long a consumer reads from the stream's nodes it was told of. */
const NODES_AGE_MS = 10_000;
const END = 0xffffffffffffffffn;

export class Consumer {
  readonly stream: string;
  readonly group: string | null;
  readonly #c: Client;
  #cursor: Cursor;
  #node: number;
  #gen: bigint | undefined;
  #nodes: Quorum | undefined;
  #nodesUntil = 0;

  /** @internal use Client.consumer or Client.consumerAt */
  constructor(c: Client, stream: string, group: string | null, cursor: Cursor, generation?: bigint) {
    const n = new TextEncoder().encode(stream).length;
    if (n === 0 || n > MAX_NAME) throw new InvalidArgumentError(`leader0: a stream name must be 1..255 bytes`);
    this.#c = c;
    this.stream = stream;
    this.group = group;
    this.#cursor = cursor.clone();
    this.#node = c.preferred(stream);
    this.#gen = generation;
  }

  /** @internal */
  static async open(c: Client, stream: string, group: string | null, start: Start): Promise<Consumer> {
    let s = start;
    let gen: bigint | undefined;
    let cursor: Cursor | null = null;
    if (s.kind === "committed") {
      if (group === null) throw new InvalidArgumentError("leader0: a committed start needs a group");
      const p = await c.positionOf(stream, group);
      gen = p.generation;
      cursor = p.cursor;
      s = s.or;
    }
    if (!cursor) {
      if (s.kind === "end" || s.kind === "time") cursor = await cursorAt(c, stream, s.kind === "end" ? END : s.timeMs);
      else if (s.kind === "beginning") cursor = new Cursor();
      else throw new InvalidArgumentError("leader0: a committed start's fallback must not be committed");
    }
    return new Consumer(c, stream, group, cursor, gen);
  }

  /** The position past every event polled: per writer log, the next sequence. */
  get cursor(): Cursor {
    return this.#cursor.clone();
  }

  /**
   * The events past the cursor, at most about maxBytes of batches, and the cursor moved past
   * them. None: caught up, as enough of the stream's nodes say (one holds every acknowledged
   * batch).
   */
  async poll(maxBytes = 1 << 20): Promise<Event[]> {
    // a batch can hold no event for this reader (the cursor is past them): read on, so an empty
    // poll still means caught up
    for (;;) {
      const { events, batches } = await this.#pollOnce(maxBytes);
      if (events.length > 0 || batches === 0) return events;
    }
  }

  async #pollOnce(maxBytes: number): Promise<{ events: Event[]; batches: number }> {
    const c = this.#c;
    if (this.#cursor.size > MAX_CURSOR_LOGS) {
      throw new InvalidArgumentError(`leader0: a cursor of ${this.#cursor.size} writer logs: more than a node reads from`);
    }
    let kept = Date.now() < this.#nodesUntil ? this.#nodes : undefined;
    const asked = !kept;
    if (!kept) {
      kept = this.#nodes = c.quorum(await c.readers(this.stream, this.#node));
      this.#nodesUntil = Date.now() + NODES_AGE_MS;
    }
    const nodes = kept.its;
    const req = ctlReadCursor(this.stream, this.#cursor, maxBytes, false);
    const need = kept.need;
    let answered = 0;
    let last: unknown;
    for (const [at, i] of nodes.entries()) {
      if (at >= kept.known && answered >= need) break; // (the client's others: asked only for want of the stream's own)
      let f;
      try {
        f = await c.call(i, K.Control, req);
      } catch (e) {
        if (e instanceof ClosedError) throw e;
        last = e;
        continue;
      }
      if (f.kind !== K.Batches && f.kind !== K.TimedBatches) {
        last = new ProtocolError(`leader0: unexpected frame kind ${f.kind} to a read`);
        continue;
      }
      answered++;
      let got;
      try {
        got = takeBatches(f.body, f.kind === K.TimedBatches, this.#cursor);
      } catch (e) {
        this.#node = i;
        throw new ProtocolError(`leader0: a read's answer from ${c.addr(i)} does not read: ${(e as Error).message}`);
      }
      if (got.batches > 0) {
        this.#node = i;
        this.#cursor = got.cursor;
        return got;
      }
    }
    // (the next read asks where the stream is. Caught up by nodes it was told of before this read, it
    // reads on, by one batch: the stream may be on more by now, and one of these be enough without
    // an acknowledged batch, ListChange rule asks_again in crates/models/src/lists.rs)
    this.#nodes = undefined;
    if (answered >= need) return { events: [], batches: asked ? 0 : 1 };
    const why = `leader0: a read of ${this.stream} needs ${need} nodes, ${answered} answered${kept.short}: ${(last as Error)?.message}`;
    if (last instanceof Leader0Error) {
      last.message = why;
      throw last;
    }
    throw new TransportError(why, { cause: last });
  }

  /** Stores the cursor as the group's position (after what was read is made durable). */
  async commit(): Promise<void> {
    if (this.group === null) throw new InvalidArgumentError("leader0: a consumer at a cursor has no group to commit to");
    if (this.#gen === undefined) this.#gen = (await this.#c.positionOf(this.stream, this.group)).generation;
    await this.#c.commitAt(this.#node, this.stream, this.group, this.#cursor, this.#gen);
  }
}

/**
 * Where a reader that starts at a time starts (2^64-1: the end; Rust's Client::cursor_at), from as
 * many of the stream's nodes as meet every two that acknowledged a batch: one node behind, or that
 * holds nothing of the stream yet, answers a start before events logged long before that time
 * (crates/models/src/start_time.rs, rule `quorum`).
 */
async function cursorAt(c: Client, stream: string, timeMs: bigint): Promise<Cursor> {
  const { its, total } = await c.readers(stream, c.preferred(stream));
  // (no node said where the stream is: the request's own error, if it failed)
  if (total === 0) {
    await c.control(c.preferred(stream), ctlStream("nodes", stream));
    throw new TransportError(`leader0: where a reader of ${stream} starts: no node says where the stream is`);
  }
  // (of the stream's nodes, not of those of them this client was given)
  // (with none of the names its own, every address: any of them may not be the stream's)
  const need = needOf(Math.max(total, its.length));
  if (its.length < need) {
    // (the names only help: without them the error is this one still)
    const names = await c.names(stream, c.preferred(stream)).then((n) => n.join(", "), () => "(none said)");
    throw new TransportError(`leader0: where a reader of ${stream} starts needs ${need} nodes, and this client was given the addresses of ${its.length} of the stream's: spell them as the nodes name themselves: ${names}`);
  }
  const req = ctlCursorAt(stream, asU64(timeMs) ?? END);
  const answers: StartAnswer[] = [];
  let last: unknown;
  for (const i of its) {
    try {
      const f = await c.call(i, K.Control, req);
      const doc = f.kind === K.ControlResp ? parseJson(f.body) : undefined;
      if (!isObject(doc) || doc.op !== "cursor") throw new ProtocolError("leader0: unexpected answer to cursor_at");
      const [at, gaps, taken] = [doc.cursor, doc.gaps ?? [], doc.taken ?? []].map(cursorFromJson);
      answers.push({ at, gaps, taken });
    } catch (e) {
      if (e instanceof ClosedError) throw e;
      last = e;
    }
    if (answers.length === need) return startAt(answers);
  }
  throw last; // (as it came: a caller tries again what did not answer, not a refusal)
}
