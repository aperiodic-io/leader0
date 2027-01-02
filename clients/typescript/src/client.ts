// The client: a connection a node, opened on first use and dropped on any failure; each request
// to its deadline. What each call does mirrors the Go SDK's (clients/go/client.go), which
// mirrors the Rust SDK's: the comments name the function.

import { u64 } from "./bytes.ts";
import { Conn, parseAddr, type Addr, type DialOptions, type Frame } from "./conn.ts";
import { Cursor } from "./cursor.ts";
import {
  ClosedError,
  TransportError,
  InvalidArgumentError,
  type Leader0Error,
  NotSentError,
  OldProtocolError,
  OutcomeUnknownError,
  ProtocolError,
  RefusedError,
  RemoteError,
  TimeoutError,
  notSent,
} from "./errors.ts";
import { Following, followsOf } from "./follow.ts";
import { Follow, Tail } from "./feeds.ts";
import { type JsonObject, type JsonValue, asU64, isObject, parseJson } from "./json.ts";
import { epochNow, nextEpoch } from "./clock.ts";
import { Owner, fencedAbove } from "./owner.ts";
import { Consumer, type Start } from "./consumer.ts";
import { Producer, type ProducerOptions } from "./producer.ts";
import {
  Codec,
  type Entry,
  type EventIn,
  K,
  MAX_FRAME_BYTES,
  MAX_PARTS_PER_FRAME,
  ctlCommit,
  ctlPosition,
  ctlStream,
  ctlStreams,
  cursorFromJson,
  encodeAppendMany,
  encodeBatch,
  endsNewest,
  mergeLatest,
  splitAcks,
  ACK_BY_ID,
  ackLen,
} from "./wire.ts";

export interface ClientOptions {
  /** How long a request waits for its node's answer, and a dial for its node (ms; 1500). */
  rpcTimeoutMs?: number;
  /** How long an append is tried on the nodes in turn before its outcome is unknown (ms; 30000). */
  appendDeadlineMs?: number;
  /** tls:// nodes: the CAs (PEM) their certificates are checked against (none: the system's). */
  ca?: DialOptions["ca"];
  /** tls:// nodes: the name their certificate is checked for (none: the address's host). */
  serverName?: string;
  /** tls:// nodes: anything else for tls.connect (a client certificate, ...). */
  tls?: DialOptions["tls"];
}

/** One batch of appendMany. */
export interface BatchIn {
  stream: string;
  writer: string;
  epoch: bigint | number;
  firstSeq: bigint | number;
  events: readonly EventIn[];
}

export interface AppendOptions {
  /** How the payloads are compressed (default none). */
  codec?: Codec;
  /** Durable on this many nodes once acknowledged (default two, or one with one node). */
  copies?: number;
}

/** An append's attempts so far (Go's `tries`): whether one may have stored it, and why the last did not settle it. */
export interface Tries {
  attempt: number;
  /** one ended without an outcome after it may have been sent: only ever set, and the batch is never told refused after it */
  unknown: boolean;
  last: Error | undefined;
  /** the node `appendFrom` tried last */
  node?: number;
  /** not settled by its deadline: its bytes may be sent again */
  expired: boolean;
}

export const newTries = (): Tries => ({ attempt: 0, unknown: false, last: undefined, expired: false });

/** An attempt's outcome: undefined if it does not settle the append, else its error (null: stored). */
export type Settled = Leader0Error | null | undefined;

/**
 * Takes an attempt's answer (Go's tries.settle): whether it settles the append, and its outcome.
 * Refused after an attempt whose outcome was unknown, the outcome is unknown: that attempt may
 * have stored it (the Pipeline model's `unsure`).
 */
export function settle(t: Tries, f: Frame | undefined, err: unknown): Settled {
  if (err instanceof OldProtocolError || err instanceof ClosedError) {
    // a deployment to fix, or the client's end (its cause: under a request that was sent): it was
    // sent nothing more
    if (!notSent(err)) {
      t.unknown = true;
      t.last ??= err.cause as Error;
    }
    return t.unknown ? new OutcomeUnknownError(`leader0: append outcome unknown after ${t.attempt} attempts: ${t.last?.message}, then ${err.message}`, { cause: err }) : err;
  }
  if (err !== undefined) {
    t.unknown ||= !notSent(err);
    t.last = err as Error;
    return undefined;
  }
  if (!f || f.kind !== K.Ack || ackLen(f.body) !== f.body.length) {
    t.unknown = true;
    t.last = new ProtocolError(`leader0: bad ack (kind ${f?.kind}, ${f?.body.length} bytes)`);
    return undefined;
  }
  const st = f.body[0] & ~ACK_BY_ID;
  if (st <= 1) return null; // Ok, Duplicate
  if (st === 2 || st === 4) {
    // Conflict, Rejected: none of it stored, unless an attempt before may have stored it
    const reason = st === 2 ? "conflict" : "rejected";
    return t.unknown
      ? new OutcomeUnknownError(`leader0: append outcome unknown after ${t.attempt} attempts: ${t.last?.message}, then refused (status ${st})`, { refused: reason })
      : new RefusedError(`leader0: append refused (status ${st})`, reason);
  }
  // Unknown: fewer copies than asked; retry
  t.unknown = true;
  t.last = new OutcomeUnknownError(`leader0: append outcome unknown (status ${st}, ${f.body[1]} copies)`);
  return undefined;
}

const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

/**
 * The wait after `round` rounds of an append's attempts over every node: 25 ms doubled each
 * round to 1 s, drawn between half of it and all of it (crates/wire's `backoff`).
 */
export function backoffMs(round: number): number {
  const d = Math.min(25 * 2 ** Math.min(Math.max(round - 1, 0), 6), 1000);
  return d / 2 + Math.random() * (d / 2);
}

/** need: as many of n nodes as meet every two a batch is acknowledged on (n - min(n, 2) + 1). */
export const needOf = (n: number): number => n - Math.min(n, 2) + 1;

/** The stream's nodes as a node has them (`nodesOf`): indexes of this client's. */
export interface Readers {
  its: number[];
  /** how many the stream has (0: no node said) */
  total: number;
  /** whether they keep a dedup window */
  dedup: boolean;
  /** whether a node named one this client has (else every node of the client's, from start) */
  answered: boolean;
}

/** What a quorum of a stream's nodes is asked by (`Client.quorum`). */
export interface Quorum {
  /** the nodes to ask, in order */
  its: number[];
  /** how many of them, the first, the stream's nodes name */
  known: number;
  /** how many must answer */
  need: number;
  /** what an error says of nodes this client was not given */
  short: string;
}

export class Client {
  readonly rpcTimeoutMs: number;
  readonly appendDeadlineMs: number;
  readonly #addrs: Addr[];
  /** the nodes it was given, then those learnt from their answers (R21), by index as below */
  readonly #all: Addr[];
  readonly #token: string;
  readonly #dial: Omit<DialOptions, "token" | "timeoutMs">;
  readonly #links: (Conn | null)[];
  readonly #dialing: (Promise<Conn> | null)[];
  /** connections let go of that requests wait on yet (`call`) */
  readonly #left = new Set<Conn>();
  /** the node its requests go to first: the one that answered it last (`first`) */
  #at = 0;
  #closed = false;
  /** @internal whom the nodes follow (R21) */
  readonly following = new Following(this);

  private constructor(addrs: Addr[], token: string, o: ClientOptions) {
    this.#addrs = addrs;
    this.#all = [...addrs];
    this.#token = token;
    this.rpcTimeoutMs = o.rpcTimeoutMs && o.rpcTimeoutMs > 0 ? o.rpcTimeoutMs : 1500;
    this.appendDeadlineMs = o.appendDeadlineMs && o.appendDeadlineMs > 0 ? o.appendDeadlineMs : 30000;
    this.#dial = { ca: o.ca, serverName: o.serverName, tls: o.tls };
    this.#links = addrs.map(() => null);
    this.#dialing = addrs.map(() => null);
  }

  /**
   * A client of the nodes at `nodes` (tcp://host:port, or tls://host:port), presenting `token`.
   * It dials nothing yet.
   */
  static connect(nodes: readonly string[], token: string, options: ClientOptions = {}): Client {
    if (nodes.length === 0) throw new InvalidArgumentError("leader0: no nodes");
    return new Client(nodes.map(parseAddr), token, options);
  }

  /** How many nodes it was given. */
  get size(): number {
    return this.#addrs.length;
  }

  /** The nodes' addresses, as given. */
  get nodes(): string[] {
    return this.#addrs.map((a) => a.text);
  }

  addr(i: number): string {
    return this.#all[i].text;
  }

  /** @internal How many nodes it knows: those it was given, and those learnt since. */
  get count(): number {
    return this.#all.length;
  }

  /** @internal The node at address `text`, learnt if it is new (undefined: it does not read). */
  learn(text: string): number | undefined {
    const at = this.#all.findIndex((a) => a.text === text);
    if (at >= 0) return at;
    try {
      this.#dialing.push(null);
      return this.#all.push(parseAddr(text)) - 1;
    } catch {
      return undefined;
    }
  }

  /** @internal Node i's connection, if it has one open. */
  open(i: number): Conn | undefined {
    const c = this.#links[i];
    return c && !c.closed ? c : undefined;
  }

  /**
   * @internal The node a request goes to first, of every stream alike: the one that answered this
   * client last (Rust's `Client::first`). Any node of a cell takes any request; the next is asked
   * only in place of one that failed.
   */
  first(): number {
    return this.#at % this.#addrs.length;
  }

  /** @internal Node i answered: the next request goes there first. */
  answered(i: number): void {
    if (i >= 0 && i < this.#addrs.length) this.#at = i;
  }

  get closed(): boolean {
    return this.#closed;
  }

  /**
   * Closes every connection of the client's requests (those in flight fail; an append being
   * retried ends, its outcome unknown if an attempt may have stored it). A tail's, a follow's
   * connections are their own: close each.
   */
  close(): void {
    this.#closed = true;
    for (let i = 0; i < this.#links.length; i++) {
      this.#links[i]?.close(new Error("client closed"));
      this.#links[i] = null;
    }
    for (const c of this.#left) c.close(new Error("client closed"));
  }

  // ---- connections ----

  /** A connection of its own to node i (a tail's, a follow's part): NotSentError if it cannot be dialled. */
  async dial(i: number): Promise<Conn> {
    if (this.#closed) throw new ClosedError();
    try {
      return await Conn.dial(this.#all[i], { ...this.#dial, token: this.#token, timeoutMs: this.rpcTimeoutMs });
    } catch (e) {
      throw this.#notSent(e);
    }
  }

  #notSent(e: unknown): Error {
    if (this.#closed) return new ClosedError();
    if (e instanceof OldProtocolError || e instanceof ClosedError || e instanceof NotSentError) return e;
    return new NotSentError((e as Error).message, { cause: e });
  }

  #link(i: number): Promise<Conn> {
    const c = this.open(i);
    if (c) return Promise.resolve(c);
    let d = this.#dialing[i];
    if (!d) {
      // (those that wait for it are told as it is opened: a request made after goes behind theirs)
      d = Conn.dial(this.#all[i], { ...this.#dial, token: this.#token, timeoutMs: this.rpcTimeoutMs }).then(
        (c) => {
          this.#dialing[i] = null;
          if (this.#closed) {
            c.close(new Error("client closed"));
            throw new ClosedError();
          }
          this.#links[i] = c;
          return c;
        },
        (e: unknown) => {
          this.#dialing[i] = null;
          throw e;
        },
      );
      this.#dialing[i] = d;
    }
    return d;
  }

  /** Request `e` ended on node i's connection: whether it is closed, let go of for the requests to come, or kept (`call`). */
  #drop(i: number, c: Conn, e: Error): void {
    const leads = e instanceof TimeoutError && this.following.leads();
    if (leads && e.heard) return;
    if (this.#links[i] === c) this.#links[i] = null;
    if (!leads) return c.close(e);
    for (const x of this.#left) if (x.closed) this.#left.delete(x);
    this.#left.add(c);
    c.leave();
  }

  /**
   * One request to node i and its answer (`Client.call`); on any failure its connection is
   * dropped, so a hung one is not reused; but where nodes name their leader, producers' homes may
   * be on it: after a timeout one that was heard meanwhile is kept, and one that was not is closed
   * once no other request waits on it. NotSentError: it reached no node. `sends`,
   * once it is connected: whether it is to be sent still.
   */
  async call(i: number, kind: number, body: Uint8Array, sends?: (c: Conn) => boolean): Promise<Frame> {
    if (this.#closed) throw new ClosedError();
    let c: Conn;
    try {
      c = await this.#link(i);
    } catch (e) {
      throw this.#notSent(e);
    }
    if (sends && !sends(c)) throw new NotSentError("leader0: not sent: no longer wanted");
    let f: Frame;
    try {
      f = await c.request(kind, body, this.rpcTimeoutMs);
    } catch (e) {
      this.#drop(i, c, e as Error);
      throw this.#closed ? new ClosedError(undefined, notSent(e) ? undefined : { cause: e }) : e;
    }
    if (f.kind === K.Error) {
      throw new RemoteError(`leader0: remote error from ${this.addr(i)}: ${new TextDecoder().decode(f.body)}`);
    }
    return f;
  }

  /** A control request to node i, and its answer. */
  async ask(i: number, body: Uint8Array): Promise<JsonObject> {
    const f = await this.call(i, K.Control, body);
    if (f.kind !== K.ControlResp) throw new ProtocolError(`leader0: ${this.addr(i)}: unexpected frame kind ${f.kind}`);
    const doc = parseJson(f.body);
    if (!isObject(doc)) throw new ProtocolError(`leader0: ${this.addr(i)}: an answer that is no object`);
    if (doc.op === "nodes") this.following.heard(followsOf(doc) !== undefined);
    return doc;
  }

  /**
   * A control request to the first node that answers, from `start` (the one that answered last)
   * round-robin (`Client.control`): that node is the next request's first.
   */
  async control(body: Uint8Array, start = this.first()): Promise<{ node: number; doc: JsonObject }> {
    const r = await this.#inTurn(start, body);
    this.answered(r.node);
    return r;
  }

  /** `control`, that leaves the next request's first node as it is. */
  async #inTurn(start: number, body: Uint8Array): Promise<{ node: number; doc: JsonObject }> {
    const n = this.#addrs.length;
    let last: unknown = new TransportError("leader0: no node answered");
    for (let k = 0; k < n; k++) {
      const i = (start + k) % n;
      try {
        return { node: i, doc: await this.ask(i, body) };
      } catch (e) {
        if (e instanceof ClosedError) throw e;
        last = e;
      }
    }
    throw last;
  }

  // ---- appends ----

  copiesOf(copies?: number): number {
    return copies && copies > 0 ? copies : Math.min(this.#addrs.length, 2);
  }

  /**
   * Sends an Append body (u8 copies | batch) from node `node` on, round-robin, until it settles
   * or the deadline (`appendQueued`): null if stored, else why not. The next node is tried only
   * in place of one that did not settle it.
   */
  async appendFrom(node: number, body: Uint8Array, t: Tries, deadline: number): Promise<Leader0Error | null> {
    const n = this.#addrs.length;
    for (;;) {
      t.attempt++;
      t.node = node % n;
      let out: Settled;
      try {
        out = settle(t, await this.call(node % n, K.Append, body), undefined);
      } catch (e) {
        out = settle(t, undefined, e);
      }
      if (out !== undefined) return out;
      if (Date.now() >= deadline) {
        t.expired = true;
        const why = `after ${t.attempt} attempts: ${t.last?.message}`;
        return t.unknown
          ? new OutcomeUnknownError(`leader0: append outcome unknown ${why}`, { cause: t.last })
          : new NotSentError(`leader0: append reached no node ${why}`, { cause: t.last });
      }
      node = (node + 1) % n;
      if (t.attempt % n === 0) await sleep(Math.min(backoffMs(t.attempt / n), Math.max(0, deadline - Date.now())));
    }
  }

  /**
   * Appends one batch of writer log (stream, writer, epoch), its events numbered from firstSeq:
   * its identity. Tried on the node that answered this client last, then the next, with the same
   * bytes (a retry the node takes as a duplicate) until appendDeadlineMs. RefusedError: none of it is
   * stored; OutcomeUnknownError: it may be; NotSentError: no node could be dialled.
   */
  async append(
    stream: string,
    writer: string,
    epoch: bigint | number,
    firstSeq: bigint | number,
    events: readonly EventIn[],
    options: AppendOptions = {},
  ): Promise<void> {
    if (this.#closed) throw new ClosedError();
    const b = encodeBatch(stream, writer, epoch, firstSeq, events, options.codec ?? Codec.None);
    const body = appendBody(this.copiesOf(options.copies), b);
    const t = newTries();
    const err = await this.appendFrom(this.first(), body, t, Date.now() + this.appendDeadlineMs);
    if (err) throw err;
    this.answered(t.node!);
  }

  /**
   * Appends several batches in AppendMany frames (an ack each) to the node that answered this
   * client last, each one that does not settle there retried alone from the next node, as append
   * retries. Each batch's outcome, in
   * order: null if stored, else its error.
   */
  async appendMany(batches: readonly BatchIn[], options: AppendOptions = {}): Promise<(Leader0Error | null)[]> {
    if (this.#closed) throw new ClosedError();
    const n = batches.length;
    const out: (Leader0Error | null)[] = new Array(n).fill(null);
    const done: boolean[] = new Array(n).fill(false);
    const bodies: Uint8Array[] = [];
    const tries = batches.map(newTries);
    const deadline = Date.now() + this.appendDeadlineMs;
    const copies = this.copiesOf(options.copies);
    batches.forEach((b, i) => {
      try {
        bodies[i] = appendBody(copies, encodeBatch(b.stream, b.writer, b.epoch, b.firstSeq, b.events, options.codec ?? Codec.None));
      } catch (e) {
        out[i] = e as Leader0Error;
        done[i] = true;
      }
    });
    // the batches in frames of at most MAX_PARTS_PER_FRAME and of its bytes: an ack each, in
    // order (crates/models/src/append_many.rs)
    const frames: Promise<void>[] = [];
    const to = this.first();
    const mine = batches.map((_, i) => i).filter((i) => !done[i]);
    for (let at = 0; at < mine.length; ) {
      const parts: number[] = [];
      let size = 0;
      while (at < mine.length && parts.length < MAX_PARTS_PER_FRAME) {
        const len = 4 + bodies[mine[at]].length;
        if (parts.length && size + len > MAX_FRAME_BYTES - 1024) break;
        parts.push(mine[at++]);
        size += len;
      }
      frames.push(this.#appendFrame(to, parts, bodies, tries, out, done));
    }
    await Promise.all(frames);
    // what did not settle there, alone, from the next node
    await Promise.all(
      batches.map(async (_, i) => {
        if (!done[i]) out[i] = await this.appendFrom(to + 1, bodies[i], tries[i], deadline);
      }),
    );
    // (the node that stored one is the next request's first: `to`, of those the frames settled)
    const stored = out.map((x, i) => (x === null ? (tries[i].node ?? to) : undefined)).filter((x) => x !== undefined);
    if (stored.length) this.answered(stored.includes(to) ? to : stored[0]);
    return out;
  }

  async #appendFrame(
    node: number,
    parts: number[],
    bodies: Uint8Array[],
    tries: Tries[],
    out: (Leader0Error | null)[],
    done: boolean[],
  ): Promise<void> {
    const one = parts.length === 1;
    let acks: Uint8Array[] | undefined;
    let kind = 0;
    let err: unknown;
    try {
      const f = await this.call(node, one ? K.Append : K.AppendMany, one ? bodies[parts[0]] : encodeAppendMany(parts.map((i) => bodies[i])));
      kind = f.kind;
      if (one) acks = [f.body];
      else if (f.kind !== K.Ack) throw new ProtocolError(`leader0: unexpected frame kind ${f.kind} to appends`);
      else acks = splitAcks(f.body, parts.length);
    } catch (e) {
      err = e;
    }
    parts.forEach((b, j) => {
      tries[b].attempt = 1;
      const s = settle(tries[b], err === undefined ? { kind, body: acks![j] } : undefined, err);
      if (s !== undefined) {
        out[b] = s;
        done[b] = true;
      }
    });
  }

  /** A producer: a writer log of the stream at a new epoch (or the one given), numbering its events from 0 (or nextSeq). */
  producer(stream: string, writer: string, options: ProducerOptions = {}): Producer {
    return new Producer(this, stream, writer, options);
  }

  // ---- the stream's nodes ----

  /**
   * The nodes to ask for what every acknowledged batch is in, and how many must answer: of the
   * stream's nodes, all but one (as many as the client's, if no node said). Those this client knows first; its others too, if the stream has
   * more nodes than those (one this client was not given, or knows by another name): one that does
   * not hold the stream passes a read on, and gives no "nothing more" and no newest values. Then an
   * error says so too (`short`).
   */
  quorum({ its, total: said, answered }: Readers): Quorum {
    const total = said || its.length;
    const others = its.length < total ? this.#addrs.map((_, i) => i).filter((i) => !its.includes(i)) : [];
    const short = its.length < total ? ` (the stream has ${total} nodes, and this client was given the addresses of ${its.length})` : "";
    return { its: [...its, ...others], known: answered ? its.length : 0, need: needOf(total), short };
  }

  /**
   * The stream's nodes as the first node that answers from `start` has them (`nodesOf`), the one
   * asked first, first. If none names one this client has, every node of the client's from start.
   */
  async readers(stream: string, start: number): Promise<Readers> {
    return this.readersOf(start, this.control(ctlStream("nodes", stream), start));
  }

  /** @internal `readers`, by what a node answers where the stream is. */
  async readersOf(start: number, answer: Promise<{ node: number; doc: JsonObject }>): Promise<Readers> {
    const n = this.#addrs.length;
    const its: number[] = [];
    let total = 0;
    let dedup = false;
    try {
      const { node: asked, doc } = await answer;
      if (doc.op === "nodes" && Array.isArray(doc.nodes)) {
        total = doc.nodes.length;
        dedup = Array.isArray(doc.dedup);
        for (const m of doc.nodes) {
          const a = isObject(m) ? m.addr : undefined;
          if (typeof a !== "string" || its.length >= n) continue;
          const i = a === "" ? asked : this.#addrs.findIndex((x) => x.text === a);
          if (i >= 0) its.push(i);
        }
      }
    } catch (e) {
      if (e instanceof ClosedError) throw e;
    }
    if (its.length === 0) {
      return { its: Array.from({ length: n }, (_, k) => (start + k) % n), total, dedup: false, answered: false };
    }
    const k = its.indexOf(start);
    if (k > 0) [its[0], its[k]] = [its[k], its[0]];
    return { its, total, dedup, answered: true };
  }

  /** The stream's nodes by the names the first node that answers from `start` has for them; its own, which it does not say, as this client has it. */
  async names(stream: string, start: number): Promise<string[]> {
    const { node: asked, doc } = await this.control(ctlStream("nodes", stream), start);
    const nodes = Array.isArray(doc.nodes) ? doc.nodes : [];
    return nodes.map((m) => (isObject(m) && typeof m.addr === "string" && m.addr) || this.#addrs[asked].text);
  }

  /**
   * The newest epoch of `writer` the nodes of `stream` that answer Control::Ends name: the epoch
   * below which they take no batch of it (`Client::newest`). 0 if none answers (R18).
   */
  async newest(stream: string, writer: string): Promise<bigint> {
    const its = await this.readers(stream, this.first()).then(
      (r) => r.its,
      () => [], // (the client closed)
    );
    const q = ctlStream("ends", stream);
    const each = await Promise.all(
      its.map(async (i) => {
        try {
          const f = await this.call(i, K.Control, q);
          return f.kind === K.ControlResp ? endsNewest(parseJson(f.body), writer) : 0n;
        } catch {
          return 0n; // (a node that does not answer, or answers no Ends, names nothing)
        }
      }),
    );
    return each.reduce((a, b) => (b > a ? b : a), 0n);
  }

  // ---- positions ----

  /**
   * The group's position (`position`), with its generation; null if it has none. One node's
   * answer, the first that answers: a node of a cell answers it once it has applied all that the
   * leader had committed when it was asked (a barrier), so it holds every commit acknowledged
   * before the request, whichever node took that commit.
   */
  async positionOf(stream: string, group: string): Promise<{ cursor: Cursor | null; generation: bigint }> {
    const { node, doc } = await this.control(ctlPosition(group, stream));
    const generation = doc.op === "cursor" ? (doc.generation === undefined ? 0n : asU64(doc.generation)) : undefined;
    if (generation === undefined) throw new ProtocolError(`leader0: ${this.addr(node)}: unexpected answer to the position of ${group} on ${stream}`);
    return { cursor: Array.isArray(doc.cursor) ? cursorFromJson(doc.cursor) : null, generation };
  }

  /** A group's committed position on a stream, or null if none. */
  async position(stream: string, group: string): Promise<Cursor | null> {
    return (await this.positionOf(stream, group)).cursor;
  }

  /** Stores `cursor` as the group's position under `generation`. */
  async commitAt(stream: string, group: string, cursor: Cursor, generation: bigint): Promise<void> {
    const { doc } = await this.control(ctlCommit(group, stream, cursor, generation));
    if (doc.op !== "committed") throw new ProtocolError(`leader0: unexpected ${String(doc.op)} answer to a commit`);
  }

  /**
   * Takes a group back to `cursor` on purpose (none: the start), as a commit of its next
   * generation, which every node keeps over any of the one before.
   */
  async rewind(stream: string, group: string, cursor: Cursor = new Cursor()): Promise<void> {
    const { generation } = await this.positionOf(stream, group);
    await this.commitAt(stream, group, cursor, generation + 1n);
  }

  // ---- reads ----

  /** A reader of `stream` for `group` (null: none, it commits nowhere) from `start`. */
  async consumer(stream: string, group: string | null, start: Start): Promise<Consumer> {
    return Consumer.open(this, stream, group, start);
  }

  /** A reader from a cursor the caller kept (none: the beginning); it has no group. */
  consumerAt(stream: string, cursor?: Cursor): Consumer {
    return new Consumer(this, stream, null, cursor ?? new Cursor());
  }

  /** A live feed of one stream from a cursor (none: the stream's start), on a connection of its own. */
  async tail(stream: string, from?: Cursor): Promise<Tail> {
    return Tail.open(this, stream, from ?? new Cursor());
  }

  /** A live feed of a set of streams, on one connection of its own (Go's Follow). */
  async follow(streams: readonly string[]): Promise<Follow> {
    return Follow.open(this, streams);
  }

  // ---- streams ----

  /** A compacted stream's newest value of every key, by key, merged from enough of its nodes. */
  async latest(stream: string): Promise<Entry[]> {
    const { its, need, short } = this.quorum(await this.readers(stream, this.first()));
    const answers: JsonValue[] = [];
    const req = ctlStream("latest", stream);
    let last: unknown;
    for (const i of its) {
      if (answers.length >= need) break;
      try {
        const f = await this.call(i, K.Control, req);
        const doc = f.kind === K.ControlResp ? parseJson(f.body) : undefined;
        if (isObject(doc) && doc.op === "latest") answers.push(doc);
      } catch (e) {
        if (e instanceof ClosedError) throw e;
        last = e;
      }
    }
    if (answers.length < need) {
      throw new TransportError(`leader0: ${answers.length} of the ${need} nodes needed answered for latest of ${stream}${short}: ${(last as Error)?.message}`, { cause: last });
    }
    return mergeLatest(answers);
  }

  /** The names of the streams with `prefix` that hold something, in order. */
  async streams(prefix = ""): Promise<string[]> {
    const names: string[] = [];
    let after = "";
    for (;;) {
      const { doc } = await this.control(ctlStreams(prefix, after, 1000));
      const page = doc.names;
      if (doc.op !== "streams" || !Array.isArray(page) || !page.every((x) => typeof x === "string")) {
        throw new ProtocolError("leader0: unexpected answer to streams");
      }
      names.push(...(page as string[]));
      if (doc.more !== true || page.length === 0) return names;
      after = page[page.length - 1] as string;
    }
  }

  /** `deletedBelow`, asked of node `start` first (and the next request's first left as it is). */
  async #floorAt(start: number, stream: string): Promise<bigint> {
    return deletedEpoch((await this.#inTurn(start % this.#addrs.length, ctlStream("floor", stream))).doc);
  }

  /** The epoch the stream is deleted below (0: never deleted). */
  async deletedBelow(stream: string): Promise<bigint> {
    return this.#floorAt(this.first(), stream);
  }

  /**
   * Deletes the stream, every writer log of it on every node: the epoch a new writer of the name
   * needs (at or above it). Sent to one node at most, the first from the one that answered this
   * client last that takes the dial (a delete applied again would delete a writer that started in between). If it does not
   * answer, the floor risen since says it took effect; else OutcomeUnknownError (deletedBelow
   * tells later).
   */
  async delete(stream: string): Promise<bigint> {
    const n = this.#addrs.length;
    const first = this.first();
    let before: bigint | undefined;
    try {
      before = await this.#floorAt(first + 1, stream);
    } catch (e) {
      if (e instanceof ClosedError) throw e;
    }
    const req = ctlStream("delete", stream);
    let err: unknown;
    let node = first;
    // (a node that cannot be dialled was sent nothing: the next is, as Rust's MeshClient::once;
    // one sent it and not answering may have applied it, and no other is)
    for (let k = 0; k < n; k++) {
      node = (first + k) % n;
      try {
        const f = await this.call(node, K.Control, req);
        if (f.kind !== K.ControlResp) throw new ProtocolError(`leader0: unexpected frame kind ${f.kind} to a delete`);
        const below = deletedEpoch(parseJson(f.body));
        this.answered(node);
        return below;
      } catch (e) {
        err = e;
        if (!notSent(e)) break;
      }
    }
    if (err instanceof RemoteError || err instanceof ProtocolError || notSent(err)) throw err;
    if (before !== undefined) {
      try {
        const now = await this.#floorAt(node + 1, stream);
        if (now > before) return now;
      } catch {
        // (unknown it stays)
      }
    }
    throw new OutcomeUnknownError(
      `leader0: delete of ${stream}: no answer (${(err as Error).message}); the stream was deleted below ${before ?? "?"} before: once deletedBelow is above that, the delete took effect`,
      { cause: err },
    );
  }

  // ---- owned streams ----

  /** Takes the stream over at a new epoch (the clock in ns, above every one this process took). */
  async own(stream: string): Promise<Owner> {
    // a claim no node answered (its node gone mid-claim) is claimed again, newer: a newer claim
    // fences whatever the lost one did (crates/models/src/owner_rpc.rs, Claim)
    // Refused Fenced(f), claim again once at max(clock, f + 1), whoever the fence is of: the later
    // claim takes the stream over, as any takeover does (the OwnedClockAhead model in
    // crates/models/src/owned.rs, past_fence); a second refusal is the answer. An answer naming a
    // fence below the epoch claimed (a node does not say it) is not claimed past.
    let last: unknown;
    let fenced = false;
    let epoch = epochNow();
    for (let left = this.#addrs.length; left > 0; ) {
      try {
        return await Owner.takeover(this, stream, epoch);
      } catch (e) {
        last = e;
        const at = fenced ? undefined : fencedAbove(e, epoch);
        if (at !== undefined) {
          fenced = true;
          epoch = nextEpoch(epochNow(), 0n, at);
          continue;
        }
        if (!(e instanceof TransportError)) break; // (NotSent and Timeout too: claimed again, newer)
        left--;
        // newer than the claim just made, whose answer may be lost after the nodes took it
        const now = epochNow();
        epoch = now > epoch ? now : epoch < 0xffffffffffffffffn ? epoch + 1n : epoch;
      }
    }
    throw last;
  }

  /** Takes the stream over at `epoch`, above every owner before it: a majority of its nodes promise. */
  async takeover(stream: string, epoch: bigint | number): Promise<Owner> {
    return Owner.takeover(this, stream, u64(epoch, "epoch"));
  }
}

/** An Append body: u8 copies | batch. */
export function appendBody(copies: number, batch: Uint8Array): Uint8Array {
  const b = new Uint8Array(1 + batch.length);
  b[0] = copies;
  b.set(batch, 1);
  return b;
}

/** The epoch a `deleted` answer names. */
function deletedEpoch(doc: JsonValue): bigint {
  const e = isObject(doc) && doc.op === "deleted" ? asU64(doc.epoch) : undefined;
  if (e === undefined) throw new ProtocolError(`leader0: unexpected answer: ${JSON.stringify(isObject(doc) ? doc.op : doc)}`);
  return e;
}
