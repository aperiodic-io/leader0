// The client: a connection a node, opened on first use and dropped on any failure; each request
// to its deadline. What each call does mirrors the Go SDK's (clients/go/client.go) and the C
// client's (clients/c/src/client.c), which mirror the Rust SDK's: the comments name the function.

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
  notSent,
} from "./errors.ts";
import { Follow, Tail } from "./feeds.ts";
import { type JsonObject, type JsonValue, asU64, isObject, parseJson } from "./json.ts";
import { epochNow, nextEpoch } from "./clock.ts";
import { Asking, LATE, LEADERLESS, type Said, SELDOM, followsOf, lateAfter, streamOf } from "./follow.ts";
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
import { xxh3_64 } from "./xxh3.ts";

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
  unknown: boolean;
  last: Error | undefined;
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
    // a deployment to fix, or the client's end: it was sent nothing more
    return t.unknown ? new OutcomeUnknownError(`leader0: append outcome unknown after ${t.attempt} attempts: ${t.last?.message}, then ${err.message}`, { cause: err }) : err;
  }
  if (err !== undefined) {
    t.unknown ||= !notSent(err);
    t.last = err as Error;
    return undefined;
  }
  if (!f || f.kind !== K.Ack || ackLen(f.body) !== f.body.length) {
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

/** What became of an append's attempts: the answer that counts (a frame, or an error), whose it is, and whether another attempt may have stored it. */
export interface Answer {
  node: number;
  f?: Frame;
  err?: unknown;
  doubt: boolean;
}

/**
 * A frame of appends on its way (`parts` batches), and its answers, one a batch. A move puts it on
 * its way to a second node beside the first: the answer that settles a batch first counts, as with
 * a hedge (client/MC_hedge).
 */
export class Outgoing {
  readonly kind: number;
  readonly body: Uint8Array;
  readonly answer: Promise<Answer[]>;
  home = -1;
  since = 0;
  done = false;
  /** the nodes that have not answered it */
  readonly #on = new Set<number>();
  readonly #stored: (Answer | undefined)[];
  /** (held while another attempt may yet say it is stored) */
  readonly #refused: (Answer | undefined)[];
  readonly #last: (Answer | undefined)[];
  readonly #doubt: boolean[];
  #tell!: (a: Answer[]) => void;

  constructor(kind: number, body: Uint8Array, parts = 1) {
    this.kind = kind;
    this.body = body;
    this.#stored = new Array(parts).fill(undefined);
    this.#refused = new Array(parts).fill(undefined);
    this.#last = new Array(parts).fill(undefined);
    this.#doubt = new Array(parts).fill(false);
    this.answer = new Promise((r) => {
      this.#tell = r;
    });
  }

  /** When it was late, or will be. */
  get late(): number {
    return this.since + lateAfter(this.body.length);
  }

  /** Node i is its home from now on: false if it is on its way there already. */
  sent(i: number): boolean {
    this.home = i;
    this.since = performance.now();
    if (this.#on.has(i)) return false;
    this.#on.add(i);
    return true;
  }

  /**
   * Node i's answer to its attempt. Told at once if every batch is stored; a refusal only when no
   * other attempt may still say it is stored; else when it is the home's, or the last: what did
   * not settle is then tried again.
   */
  take(i: number, f: Frame | undefined, err?: unknown): void {
    this.#on.delete(i);
    if (this.done) return;
    let acks: Frame[] = [];
    const n = this.#stored.length;
    try {
      if (f && this.kind === K.AppendMany) {
        if (f.kind !== K.Ack) throw new ProtocolError(`leader0: unexpected frame kind ${f.kind} to appends`);
        acks = splitAcks(f.body, n).map((body) => ({ kind: K.Ack, body }));
      } else if (f) acks = [f];
    } catch (e) {
      err = e;
    }
    for (let k = 0; k < n; k++) {
      const t = newTries();
      const a: Answer = { node: i, f: err === undefined ? acks[k] : undefined, err, doubt: false };
      const s = settle(t, a.f, err);
      if (s === undefined) {
        this.#last[k] = a;
        this.#doubt[k] ||= t.unknown;
      } else if (s === null) this.#stored[k] = a;
      else this.#refused[k] = a;
    }
    const out = this.#on.size > 0;
    const waits = this.#refused.some((a, k) => a && !this.#stored[k]);
    if (out && !this.#stored.every((a) => a) && (waits || i !== this.home)) return;
    this.done = true;
    // (doubt: tried again beside an attempt that may store it)
    this.#tell(this.#stored.map((a, k) => ({ ...(a ?? this.#refused[k] ?? this.#last[k]!), doubt: this.#doubt[k] || out })));
  }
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

/** Waits `ms`, or for `p` if that is sooner. It holds no process open: what is waited for does. */
function idle(ms: number, p?: Promise<unknown>): Promise<void> {
  return new Promise((resolve) => {
    const timer = setTimeout(resolve, ms);
    timer.unref();
    void p?.then(() => {
      clearTimeout(timer);
      resolve();
    });
  });
}

/** How long appends that begin at a node go on at the one that took one in its place. */
const AWAY_FOR_MS = 10_000;

export class Client {
  readonly rpcTimeoutMs: number;
  readonly appendDeadlineMs: number;
  readonly #addrs: Addr[];
  readonly #token: string;
  readonly #dial: Omit<DialOptions, "token" | "timeoutMs">;
  readonly #links: (Conn | null)[];
  readonly #dialing: (Promise<Conn> | null)[];
  /** preferred node -> the node that took an append in its place, and until when */
  readonly #detours = new Map<number, { node: number; until: number }>();
  /** the appends on their way, by home and in their order, and the homes watched for late ones (follow.ts) */
  readonly #out: Set<Outgoing>[];
  readonly #watched = new Set<number>();
  /** the home that each one's appends moved to; the connection left there, and how much it had said */
  readonly #moved = new Map<number, number>();
  readonly #left = new Map<number, { c: Conn; heard: number }>();
  /** until when no node is asked whom it follows */
  #leaderless = 0;
  #closed = false;

  private constructor(addrs: Addr[], token: string, o: ClientOptions) {
    this.#addrs = addrs;
    this.#token = token;
    this.rpcTimeoutMs = o.rpcTimeoutMs && o.rpcTimeoutMs > 0 ? o.rpcTimeoutMs : 1500;
    this.appendDeadlineMs = o.appendDeadlineMs && o.appendDeadlineMs > 0 ? o.appendDeadlineMs : 30000;
    this.#dial = { ca: o.ca, serverName: o.serverName, tls: o.tls };
    this.#links = addrs.map(() => null);
    this.#dialing = addrs.map(() => null);
    this.#out = addrs.map(() => new Set());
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
    return this.#addrs[i].text;
  }

  /** The node a stream's requests try first: xxh3(stream) % nodes, as every SDK picks it. */
  preferred(stream: string): number {
    return Number(xxh3_64(stream) % BigInt(this.#addrs.length));
  }

  /**
   * The node an append that begins at `preferred` is sent to first: a node that did not settle
   * one lately is left for the one that did (a node cut off from its cluster answers only after
   * its timeout, if it does).
   */
  from(preferred: number): number {
    const d = this.#detours.get(preferred);
    return this.homeOf(d && performance.now() < d.until ? d.node : preferred);
  }

  /** The node whose appends go first where node i was the first to try: i, or the leader they moved to. */
  homeOf(i: number): number {
    for (let to; (to = this.#moved.get(i)) !== undefined; ) i = to; // (a move makes its target its own home: the way ends)
    return i;
  }

  /** Where the retries of a batch sent to `sentTo` begin: the node that has since taken one in `home`'s place, else the next one. */
  after(home: number, sentTo: number): number {
    const node = this.from(home);
    return node !== sentTo ? node : sentTo + 1;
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
  }

  // ---- connections ----

  /** A connection of its own to node i (a tail's, a follow's part): NotSentError if it cannot be dialled. */
  async dial(i: number): Promise<Conn> {
    if (this.#closed) throw new ClosedError();
    try {
      return await Conn.dial(this.#addrs[i], { ...this.#dial, token: this.#token, timeoutMs: this.rpcTimeoutMs });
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
    const c = this.#links[i];
    if (c && !c.closed) return Promise.resolve(c);
    let d = this.#dialing[i];
    if (!d) {
      d = Conn.dial(this.#addrs[i], { ...this.#dial, token: this.#token, timeoutMs: this.rpcTimeoutMs })
        .then((c) => {
          if (this.#closed) {
            c.close(new Error("client closed"));
            throw new ClosedError();
          }
          this.#links[i] = c;
          return c;
        })
        .finally(() => {
          this.#dialing[i] = null;
        });
      this.#dialing[i] = d;
    }
    return d;
  }

  #drop(i: number, c: Conn, err: Error): void {
    if (this.#links[i] === c) this.#links[i] = null;
    c.close(err);
  }

  /**
   * One request to node i and its answer (`Client.call`); on any failure its connection is
   * dropped, so a hung one is not reused. NotSentError: it reached no node.
   */
  async call(i: number, kind: number, body: Uint8Array): Promise<Frame> {
    if (this.#closed) throw new ClosedError();
    let c: Conn;
    try {
      c = await this.#link(i);
    } catch (e) {
      throw this.#notSent(e);
    }
    let f: Frame;
    try {
      f = await c.request(kind, body, this.rpcTimeoutMs);
    } catch (e) {
      this.#drop(i, c, e as Error);
      throw this.#closed ? new ClosedError() : e;
    }
    if (f.kind === K.Error) {
      throw new RemoteError(`leader0: remote error from ${this.#addrs[i].text}: ${new TextDecoder().decode(f.body)}`);
    }
    return f;
  }

  /** A control request to the first node that answers, from `start` round-robin (`Client.control`). */
  async control(start: number, body: Uint8Array): Promise<{ node: number; doc: JsonObject }> {
    const n = this.#addrs.length;
    let last: unknown = new TransportError("leader0: no node answered");
    for (let k = 0; k < n; k++) {
      const i = (start + k) % n;
      try {
        const f = await this.call(i, K.Control, body);
        if (f.kind !== K.ControlResp) throw new ProtocolError(`leader0: ${this.addr(i)}: unexpected frame kind ${f.kind}`);
        const doc = parseJson(f.body);
        if (!isObject(doc)) throw new ProtocolError(`leader0: ${this.addr(i)}: an answer that is no object`);
        return { node: i, doc };
      } catch (e) {
        if (e instanceof ClosedError) throw e;
        last = e;
      }
    }
    throw last;
  }

  // ---- following the leader (follow.ts) ----

  /** Sends a frame of appends to node i, and to the leader they move to if it stops answering: each batch's answer. */
  async send(i: number, kind: number, body: Uint8Array, parts = 1): Promise<Answer[]> {
    const o = new Outgoing(kind, body, parts);
    this.#attempt(this.#leftSilent(i) ? this.homeOf(i) : i, o);
    const a = await o.answer;
    this.#out[o.home].delete(o);
    return a;
  }

  /** Puts `o` on its way to node i, its home from now on, unless it is already. */
  #attempt(i: number, o: Outgoing): void {
    if (o.sent(i)) {
      this.call(i, o.kind, o.body).then(
        (f) => o.take(i, f),
        (e: unknown) => o.take(i, undefined, e),
      );
    }
    this.#out[i].add(o);
    if (this.#addrs.length > 1 && !this.#watched.has(i)) {
      this.#watched.add(i);
      void this.#watch(i);
    }
  }

  /**
   * Whether the client moved off node i, which has said nothing since: it is no home until then
   * (rule heard). One whose connection went is dialled first, and its hello heard.
   */
  #leftSilent(i: number): boolean {
    const l = this.#left.get(i);
    return l !== undefined && l.c === this.#links[i] && !l.c.closed && l.c.heard === l.heard;
  }

  /** The append of home i that is late first. */
  #late(i: number): Outgoing | undefined {
    let first: Outgoing | undefined;
    for (const o of this.#out[i]) if (!o.done && (!first || o.late < first.late)) first = o;
    return first;
  }

  /** Has home i's late appends looked for, while any is unanswered: a loop a home, not a timer an append. */
  async #watch(i: number): Promise<void> {
    for (let o; !this.#closed && (o = this.#late(i)); ) {
      const wait = o.late - performance.now();
      if (wait > 0) {
        await idle(wait);
        continue;
      }
      if (performance.now() >= this.#leaderless) await this.#follow(i, o);
      await idle(LATE);
    }
    this.#watched.delete(i); // (in the step that found none: one queued after it is watched)
  }

  /**
   * Asks node i and the others whom they follow, a round at a time (follow.Asking), once for all
   * that waits on it, until it answers its appends or they moved to the leader another names. The
   * nodes are asked of the stream of an append of theirs, which the token may write.
   */
  async #follow(i: number, o: Outgoing): Promise<void> {
    const question = ctlStream("nodes", streamOf(o.kind, o.body));
    const began = performance.now();
    const ms = (t: number): number => Math.floor(t - began);
    const a = new Asking(this.#addrs.length, i);
    let out = 0;
    let bell = (): void => {};
    const ask = async (k: number): Promise<void> => {
      out++;
      let ok = true;
      let s: Said | undefined;
      try {
        s = followsOf(k, this.nodes, parseJson((await this.call(k, K.Control, question)).body));
      } catch (e) {
        ok = e instanceof RemoteError || e instanceof ProtocolError; // (an answer that says nothing of a leader)
      }
      out--;
      a.said(k, ok, s);
      bell();
    };
    const heard = (wait: number): Promise<void> => {
      const answer = new Promise<void>((r) => {
        bell = r;
      });
      return idle(wait, answer);
    };
    while (!this.#closed) {
      if (a.leaderless) {
        this.#leaderless = performance.now() + LEADERLESS;
        return;
      }
      const first = this.#late(i);
      if (!first || first.late > performance.now()) {
        // (it answers its appends, or others have. What was asked is heard all the same, or a
        // cluster that names no leader, slower than LATE, would be asked with every append)
        if (a.led || out === 0) return;
        await heard(LATE);
        continue;
      }
      for (const k of a.next(ms(performance.now()), ms(first.late))) void ask(k);
      for (;;) {
        const to = a.to(ms(performance.now()));
        if (to !== undefined && (await this.#move(i, to))) return;
        const now = ms(performance.now());
        if (now >= a.round) break;
        await heard(a.wake(now) - now);
      }
    }
  }

  /**
   * Makes node `to` the home of every writer whose home node i was, and sends it what i has not
   * answered, in its order, the same bytes, beside the attempts i still has. Not to a node that was
   * left itself and has said nothing since, nor to one that cannot be reached soon (the home may
   * answer meanwhile, or another be named): false.
   */
  async #move(i: number, to: number): Promise<boolean> {
    if (this.#leftSilent(to)) return false;
    let there = false;
    const dial = this.#link(to).then(
      () => {
        there = true;
      },
      () => {},
    );
    await idle(SELDOM, dial);
    if (!there || this.#leftSilent(to)) return false;
    const moving = [...this.#out[i]].filter((o) => !o.done);
    if (moving.length === 0) return true; // (settled meanwhile: nothing to move for)
    const c = this.#links[i];
    if (c) this.#left.set(i, { c, heard: c.heard });
    this.#left.delete(to);
    this.#moved.delete(to);
    this.#moved.set(i, to);
    for (const o of moving) {
      this.#out[i].delete(o);
      this.#attempt(to, o);
    }
    return true;
  }

  // ---- appends ----

  copiesOf(copies?: number): number {
    return copies && copies > 0 ? copies : Math.min(this.#addrs.length, 2);
  }

  /**
   * Sends an Append body (u8 copies | batch) from node `node` on, round-robin, until it settles
   * or the deadline (`appendQueued`): null if stored, else why not. `home`: the preferred node,
   * where `node` is already one after it.
   */
  async appendFrom(node: number, body: Uint8Array, t: Tries, deadline: number, home?: number): Promise<Leader0Error | null> {
    const n = this.#addrs.length;
    const passed = home !== undefined;
    if (home === undefined) {
      home = node % n;
      node = this.from(home);
    }
    for (;;) {
      t.attempt++;
      const [a] = await this.send(node % n, K.Append, body);
      node = a.node;
      t.unknown ||= a.doubt;
      const out = settle(t, a.f, a.err);
      if (out !== undefined) {
        if (out === null && (passed || t.attempt > 1)) {
          if (node % n === home) this.#detours.delete(home);
          else if (this.from(home) !== node % n) this.#detours.set(home, { node: node % n, until: performance.now() + AWAY_FOR_MS });
        }
        return out;
      }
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
   * its identity. Tried on the stream's preferred node, then the next, with the same bytes (a
   * retry the node takes as a duplicate) until appendDeadlineMs. RefusedError: none of it is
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
    const err = await this.appendFrom(this.preferred(stream), body, newTries(), Date.now() + this.appendDeadlineMs);
    if (err) throw err;
  }

  /**
   * Appends several batches: those of one preferred node in one AppendMany frame (an ack each),
   * each one that does not settle there retried alone as append retries. Each batch's outcome, in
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
    // each preferred node's batches in frames of at most MAX_PARTS_PER_FRAME and of its bytes:
    // an ack each, in order (crates/models/src/append_many.rs)
    const frames: Promise<void>[] = [];
    const sentTo: number[] = [];
    for (let node = 0; node < this.#addrs.length; node++) {
      const mine = batches.map((_, i) => i).filter((i) => !done[i] && this.preferred(batches[i].stream) === node);
      let at = 0;
      const to = this.from(node);
      while (at < mine.length) {
        const parts: number[] = [];
        let size = 0;
        while (at < mine.length && parts.length < MAX_PARTS_PER_FRAME) {
          const len = 4 + bodies[mine[at]].length;
          if (parts.length && size + len > MAX_FRAME_BYTES - 1024) break;
          parts.push(mine[at++]);
          size += len;
        }
        frames.push(this.#appendFrame(to, parts, bodies, tries, out, done, sentTo));
      }
    }
    await Promise.all(frames);
    // what did not settle there, alone, from the next node
    await Promise.all(
      batches.map(async (b, i) => {
        if (done[i]) return;
        const home = this.preferred(b.stream);
        out[i] = await this.appendFrom(this.after(home, sentTo[i]), bodies[i], tries[i], deadline, home);
      }),
    );
    return out;
  }

  async #appendFrame(
    node: number,
    parts: number[],
    bodies: Uint8Array[],
    tries: Tries[],
    out: (Leader0Error | null)[],
    done: boolean[],
    sentTo: number[],
  ): Promise<void> {
    const one = parts.length === 1;
    const body = one ? bodies[parts[0]] : encodeAppendMany(parts.map((i) => bodies[i]));
    const answers = await this.send(node, one ? K.Append : K.AppendMany, body, parts.length);
    parts.forEach((b, j) => {
      const a = answers[j];
      sentTo[b] = a.node;
      tries[b].attempt = 1;
      tries[b].unknown = a.doubt;
      const s = settle(tries[b], a.f, a.err);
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
    const n = this.#addrs.length;
    const its: number[] = [];
    let total = 0;
    let dedup = false;
    try {
      const { node: asked, doc } = await this.control(start, ctlStream("nodes", stream));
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
    const { node: asked, doc } = await this.control(start, ctlStream("nodes", stream));
    const nodes = Array.isArray(doc.nodes) ? doc.nodes : [];
    return nodes.map((m) => (isObject(m) && typeof m.addr === "string" && m.addr) || this.#addrs[asked].text);
  }

  /**
   * The newest epoch of `writer` the nodes of `stream` that answer Control::Ends name: the epoch
   * below which they take no batch of it (`Client::newest`). 0 if none answers (R18).
   */
  async newest(stream: string, writer: string): Promise<bigint> {
    const its = await this.readers(stream, this.preferred(stream)).then(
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

  /** The group's position from enough of the client's nodes (`position`), with its generation; null if none has one. */
  async positionOf(stream: string, group: string): Promise<{ cursor: Cursor | null; generation: bigint }> {
    const n = this.#addrs.length;
    const start = this.preferred(stream);
    const need = needOf(n);
    const req = ctlPosition(group, stream);
    let answered = 0;
    let found = false;
    let best = new Cursor();
    let gen = 0n;
    let last: unknown;
    for (let k = 0; k < n && answered < need; k++) {
      const i = (start + k) % n;
      let doc: JsonValue;
      try {
        const f = await this.call(i, K.Control, req);
        if (f.kind !== K.ControlResp) continue;
        doc = parseJson(f.body);
      } catch (e) {
        if (e instanceof ClosedError) throw e;
        last = e;
        continue;
      }
      if (!isObject(doc) || doc.op !== "cursor") continue;
      const g = doc.generation === undefined ? 0n : asU64(doc.generation);
      if (g === undefined) continue;
      answered++;
      if (!Array.isArray(doc.cursor)) continue;
      const c = cursorFromJson(doc.cursor);
      // the join of two of a group's positions (`joinPositions`): the higher generation's whole;
      // of one, per writer log the further
      if (!found || g > gen) {
        best = new Cursor();
        gen = g;
      }
      found = true;
      if (g === gen) {
        for (const e of c.entries()) {
          const have = best.get(e.writer, e.epoch);
          if (have === undefined || e.seq > have) best.set(e.writer, e.epoch, e.seq);
        }
      }
    }
    if (answered === 0) {
      throw new TransportError(`leader0: no node answered for the position of ${group} on ${stream}: ${(last as Error)?.message}`, { cause: last });
    }
    return { cursor: found ? best : null, generation: gen };
  }

  /** A group's committed position on a stream, or null if none. It is read from the nodes this client was given, not the stream's: give it every node. */
  async position(stream: string, group: string): Promise<Cursor | null> {
    return (await this.positionOf(stream, group)).cursor;
  }

  async commitAt(node: number, stream: string, group: string, cursor: Cursor, generation: bigint): Promise<void> {
    const { doc } = await this.control(node, ctlCommit(group, stream, cursor, generation));
    if (doc.op !== "committed") throw new ProtocolError(`leader0: unexpected ${String(doc.op)} answer to a commit`);
  }

  /**
   * Takes a group back to `cursor` on purpose (none: the start), as a commit of its next
   * generation, which every node keeps over any of the one before.
   */
  async rewind(stream: string, group: string, cursor: Cursor = new Cursor()): Promise<void> {
    const { generation } = await this.positionOf(stream, group);
    await this.commitAt(this.preferred(stream), stream, group, cursor, generation + 1n);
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

  /** A live feed of a set of streams, each on its preferred node, merged here (Go's Follow). */
  async follow(streams: readonly string[]): Promise<Follow> {
    return Follow.open(this, streams);
  }

  // ---- streams ----

  /** A compacted stream's newest value of every key, by key, merged from enough of its nodes. */
  async latest(stream: string): Promise<Entry[]> {
    const { its, need, short } = this.quorum(await this.readers(stream, this.preferred(stream)));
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
      const { doc } = await this.control(0, ctlStreams(prefix, after, 1000));
      const page = doc.names;
      if (doc.op !== "streams" || !Array.isArray(page) || !page.every((x) => typeof x === "string")) {
        throw new ProtocolError("leader0: unexpected answer to streams");
      }
      names.push(...(page as string[]));
      if (doc.more !== true || page.length === 0) return names;
      after = page[page.length - 1] as string;
    }
  }

  async #floorAt(start: number, stream: string): Promise<bigint> {
    return deletedEpoch((await this.control(start % this.#addrs.length, ctlStream("floor", stream))).doc);
  }

  /** The epoch the stream is deleted below (0: never deleted). */
  async deletedBelow(stream: string): Promise<bigint> {
    return this.#floorAt(this.preferred(stream), stream);
  }

  /**
   * Deletes the stream, every writer log of it on every node: the epoch a new writer of the name
   * needs (at or above it). Sent to one node at most, the first from the stream's that takes the
   * dial (a delete applied again would delete a writer that started in between). If it does not
   * answer, the floor risen since says it took effect; else OutcomeUnknownError (deletedBelow
   * tells later).
   */
  async delete(stream: string): Promise<bigint> {
    const n = this.#addrs.length;
    const first = this.preferred(stream);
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
        return deletedEpoch(parseJson(f.body));
      } catch (e) {
        err = e;
        if (!notSent(e)) break;
      }
    }
    if (err instanceof RemoteError || err instanceof ProtocolError || err instanceof ClosedError || notSent(err)) throw err;
    if (before !== undefined) {
      try {
        const now = await this.#floorAt(node + 1, stream);
        if (now > before) return now;
      } catch (e) {
        if (e instanceof ClosedError) throw e;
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
