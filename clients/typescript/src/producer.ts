// A producer (Go's Producer): one writer log of a stream, numbering
// its events. A flush sends the events buffered as one batch without waiting for its ack: up to
// 128 batches (8 MiB) wait for theirs at once, and past that a flush waits for the oldest. sync
// waits for every one, oldest first, each retried with its very bytes on the next node.

import { u64 } from "./bytes.ts";
import { Home, type Out } from "./follow.ts";
import type { Client, Settled, Tries } from "./client.ts";
import { appendBody, newTries, settle } from "./client.ts";
import { epochNow, nextEpoch } from "./clock.ts";
import type { Frame } from "./conn.ts";
import { InvalidArgumentError, type Leader0Error, OutcomeUnknownError, RefusedError, StillInFlightError } from "./errors.ts";
import type { JsonValue } from "./json.ts";
import { Codec, type EventIn, K, MAX_EVENTS, encodeBatch } from "./wire.ts";
import { hasZstd } from "./zstd.ts";
import { MAX_KEY, dedupKey, xxh3_64 } from "./xxh3.ts";
import { asBytes, utf8 } from "./bytes.ts";

/** The events per batch before isFull asks for a flush. */
export const MAX_BATCH_EVENTS = 4096;
/** The bytes per batch before isFull asks for a flush. */
export const MAX_PRODUCER_BYTES = 1 << 20;
/** The batches a producer keeps waiting for their acks, and their bytes (Go's MaxInFlight). */
export const MAX_IN_FLIGHT = 128;
export const MAX_IN_FLIGHT_BYTES = 8 * MAX_PRODUCER_BYTES;

export interface ProducerOptions {
  /** The log's epoch (default: a new one, the clock in ns above every one this process took). */
  epoch?: bigint | number;
  /** The sequence its next event takes (default 0). */
  nextSeq?: bigint | number;
  /** How its batches' payloads are compressed (default zstd where the runtime has it, else none). */
  codec?: Codec;
}

/** A batch flushed and not yet settled: its Append body, its attempts, and its first attempt's answer while it waits. */
interface Flight {
  body: Uint8Array;
  t: Tries;
  /** when it was flushed */
  since: number;
  deadline: number;
  first: Promise<{ f?: Frame; err?: unknown }> | null;
  /** its home sends it, where nodes name their leader (R21) */
  out?: Out;
}

export class Producer {
  readonly stream: string;
  readonly writer: string;
  codec: Codec;
  readonly #c: Client;
  #epoch: bigint;
  #next: bigint;
  #events: { timeUs: bigint; key: Uint8Array; payload: Uint8Array }[] = [];
  #bytes = 0;
  readonly #fl: Flight[] = [];
  #flBytes = 0;
  #asked = false;
  #home = 0;
  /** the node the first attempts go to, one while any waits for its answer */
  #at = 0;
  #copies: number;
  /** @internal where its appends go, where nodes name their leader (R21) */
  readonly home: Home;
  #lock: Promise<unknown> = Promise.resolve();

  /** @internal use Client.producer */
  constructor(c: Client, stream: string, writer: string, o: ProducerOptions) {
    for (const [what, n] of [
      ["stream", stream],
      ["writer", writer],
    ]) {
      const len = utf8(n).length;
      if (len === 0 || len > 255) throw new InvalidArgumentError(`leader0: a ${what} name must be 1..255 bytes`);
    }
    this.#c = c;
    this.#copies = Math.min(c.size, 2);
    this.stream = stream;
    this.home = new Home(c, stream);
    this.writer = writer;
    this.#epoch = o.epoch === undefined ? epochNow() : u64(o.epoch, "epoch");
    this.#next = o.nextSeq === undefined ? 0n : u64(o.nextSeq, "nextSeq");
    this.codec = o.codec ?? (hasZstd ? Codec.Zstd : Codec.None);
  }

  /**
   * The log's epoch: a new one after a batch of it was refused or its outcome is unknown
   * (`Producer.finish`), past the newest epoch of its writer the stream's nodes name if a node's
   * fence refused it (R18).
   */
  get epoch(): bigint {
    return this.#epoch;
  }

  /** The sequence the next event buffered takes. */
  get nextSeq(): bigint {
    return this.#next + BigInt(this.#events.length);
  }

  /** The batches flushed and not yet settled. */
  get inFlight(): number {
    return this.#fl.length;
  }

  /** Buffers an event with its dedup id (empty: never deduplicated), sent as dedupKey says. */
  send(timeUs: bigint | number, id: Uint8Array | string, payload: Uint8Array | string): void {
    this.put(timeUs, dedupKey(id), payload);
  }

  /** Buffers an event of a compacted stream: key is its compaction key, kept as it is. */
  put(timeUs: bigint | number, key: Uint8Array | string, payload: Uint8Array | string): void {
    const k = asBytes(key);
    const p = asBytes(payload);
    if (k.length > MAX_KEY) throw new InvalidArgumentError("leader0: a key of more than 1024 bytes");
    if (this.#events.length >= MAX_EVENTS) throw new InvalidArgumentError("leader0: a batch of more than 65536 events: flush");
    this.#events.push({ timeUs: u64(timeUs, "timeUs"), key: k, payload: p });
    this.#bytes += k.length + p.length;
  }

  /** Whether the buffered events make a full batch (4096 events or 1 MiB): flush. */
  isFull(): boolean {
    return this.#events.length >= MAX_BATCH_EVENTS || this.#bytes >= MAX_PRODUCER_BYTES;
  }

  /**
   * Sends the buffered events as one batch and numbers on past them, without waiting for its
   * ack; past a full window it first waits for the oldest (its outcome thrown if not stored).
   */
  flush(): Promise<void> {
    return this.#serial(() => this.#flush());
  }

  /**
   * Flushes what is buffered, then waits for every batch sent to settle, oldest first. StillInFlightError at the oldest's
   * deadline: it is kept, the oldest still, and the next flush or sync sends it again; no batch
   * after it is told acknowledged first. RefusedError (or OutcomeUnknownError, refused after an
   * attempt that may have stored it): that batch and every one after it in its epoch (they lie
   * past its gap, never read: lost unless sent again, this sync's own flush included); the
   * producer goes on in a new epoch from sequence 0, the events still buffered (a flush that
   * threw waiting for room) in it.
   */
  sync(): Promise<void> {
    return this.#serial(async () => {
      await this.#flush();
      while (this.#fl.length) await this.#settleOldest();
    });
  }

  #serial<T>(fn: () => Promise<T>): Promise<T> {
    const p = this.#lock.then(fn, fn);
    this.#lock = p.catch(() => undefined);
    return p;
  }

  async #flush(): Promise<void> {
    if (this.#events.length === 0) return;
    const n = this.#events.length;
    const b = encodeBatch(this.stream, this.writer, this.#epoch, this.#next, this.#events as EventIn[], this.codec);
    await this.#homeOf();
    // (room in the window: the oldest settled first, as many as it takes)
    while (this.#fl.length && (this.#fl.length === MAX_IN_FLIGHT || this.#flBytes + b.length + 1 > MAX_IN_FLIGHT_BYTES)) {
      await this.#settleOldest();
    }
    const f: Flight = { body: appendBody(this.#copies, b), t: newTries(), since: performance.now(), deadline: Date.now() + this.#c.appendDeadlineMs, first: null };
    const homed = this.#c.following.leads() || this.home.out.size > 0;
    // (behind a batch waiting for a send, none goes ahead of it)
    const behind = homed || this.#fl.some((x) => x.first === null);
    // (with batches unanswered at #at, leaving would let this one overtake them: it moves once none is)
    const waiting = homed || this.#fl.some((x) => x.first !== null);
    this.#fl.push(f);
    this.#flBytes += f.body.length;
    // (only the events in this batch: one sent while it waited stays for the next flush)
    const sent = this.#events.splice(0, n);
    this.#next += BigInt(n);
    for (const e of sent) this.#bytes -= e.key.length + e.payload.length;
    if (homed) this.#toHome();
    else if (!behind) {
      if (!waiting) this.#at = this.#c.from(this.#home);
      f.first = this.#c.call(this.#at, K.Append, f.body).then(
        (fr) => ({ f: fr }),
        (err: unknown) => ({ err }),
      );
      // (nobody may be waiting for it: late, it has the nodes asked all the same)
      const { following } = this.#c;
      void following.learn(this.stream, this.#at, f.since, f.first).then(() => {
        if (f.first && following.leads()) void this.#serial(async () => this.#toHome());
      });
    }
  }

  /**
   * Once: the stream's nodes, and as many copies as they say, two at most. Without a dedup window
   * a writer's log goes to a node of its own among them (xxh3 of stream NUL writer); with one,
   * every writer's to the first, whose index meets each copy of an event (`Producer.Flush`). Where
   * nodes name their leader, its home is the first they list, whatever the writer (R21, rule 1).
   */
  async #homeOf(): Promise<void> {
    if (this.#asked) return;
    const c = this.#c;
    this.#home = c.preferred(this.stream);
    const answer = c.following.where(this.stream, this.#home);
    const r = await c.readersOf(this.#home, answer);
    if (r.total > 0) this.#copies = Math.min(r.total, 2); // (by whatever names; what a node said stands while none says)
    let first: number | undefined;
    if (r.total > 0 && c.following.leads()) {
      const { node, doc } = await answer;
      first = c.following.member(node, (doc.nodes as JsonValue[])[0]);
    }
    if (!r.answered && first === undefined) return; // (asked again by the next flush)
    const s = utf8(this.stream);
    const w = utf8(this.writer);
    const key = new Uint8Array(s.length + 1 + w.length);
    key.set(s);
    key.set(w, s.length + 1);
    this.#home = r.dedup || r.its.length < 2 ? r.its[0] : r.its[Number(xxh3_64(key) % BigInt(r.its.length))];
    // (else its appends had one already; the first the node lists, unless the home stored one of its own: rules 1 and 6)
    if (!this.home.count) this.home.begin(first === undefined ? this.#home : this.home.listed(first));
    this.#asked = true;
  }

  /** Has its home send the batches it does not yet, in their order, those out already waited for there too. */
  #toHome(): void {
    let i = this.#fl.length;
    while (i > 0 && !this.#fl[i - 1].out) i--;
    const mine = this.#fl.slice(i);
    const out = mine.some((f) => f.first);
    if (out || !this.home.count) this.home.begin(out ? this.#at : this.#home);
    for (const f of mine) {
      f.out = this.home.give(f.body, f.t, f.since, f.first);
      f.first = null;
    }
  }

  /**
   * Settles the oldest batch (`appendQueued`): its first attempt's answer, else its attempts alone
   * from the next node, the same bytes, till its deadline.
   */
  async #settleOldest(): Promise<void> {
    const f = this.#fl[0];
    const { following } = this.#c;
    if (f.first && !following.leads()) await following.learn(this.stream, this.#at, f.since, f.first);
    if (!f.out && following.leads()) this.#toHome();
    if (f.out) {
      let timer: ReturnType<typeof setTimeout> | undefined;
      const late = new Promise<undefined>((r) => (timer = setTimeout(() => r(undefined), Math.min(Math.max(f.deadline - Date.now(), 0), 2 ** 31 - 1))));
      const out = await Promise.race([f.out.told, late]);
      clearTimeout(timer);
      if (out !== undefined) return this.#settled(out);
      f.deadline = Date.now() + this.#c.appendDeadlineMs; // (its home goes on sending it)
      throw new StillInFlightError(`leader0: append outcome unknown so far, sent again: ${f.t.last?.message ?? "no answer"}`, f.t.unknown || f.out.flying > 0, { cause: f.t.last });
    }
    if (f.first) {
      const a = await f.first;
      f.first = null;
      f.t.attempt++;
      const out = settle(f.t, a.f, a.err);
      if (out !== undefined) return this.#settled(out);
    }
    if (Date.now() >= f.deadline) {
      // (never answered: unknown at its deadline, sent again by the next sync)
      f.deadline = Date.now() + this.#c.appendDeadlineMs;
      throw new StillInFlightError(`leader0: append outcome unknown so far, sent again: ${f.t.last?.message}`, f.t.unknown, { cause: f.t.last });
    }
    // (tried before: on from where that ended, or a few nodes would take all of the short waits)
    const from = f.t.node === undefined ? this.#c.after(this.#home, this.#at) : f.t.node + 1;
    const out = await this.#c.appendFrom(from, f.body, f.t, f.deadline, this.#home);
    if (f.t.expired) {
      f.t.expired = false;
      f.deadline = Date.now() + this.#c.appendDeadlineMs; // (its next try's)
      throw new StillInFlightError(`leader0: append outcome unknown so far, sent again: ${out?.message}`, f.t.unknown, { cause: out });
    }
    return this.#settled(out);
  }

  async #settled(out: Settled): Promise<void> {
    if (out === null || out === undefined) {
      const f = this.#fl.shift()!;
      this.#flBytes -= f.body.length;
      return;
    }
    // every batch the window holds told refused: past a refused batch of its epoch, stored or
    // not, none is read (Go's gate); the producer goes on in a new epoch from 0 (Go's finish).
    // Refused by a node's fence (Rejected), past the newest epoch of the writer its nodes name,
    // which a producer whose clock is ahead of this one's may hold (R18; the CursorBound model,
    // NewestPlusOne): else past its own and the clock
    this.home.end();
    this.#fl.length = 0;
    this.#flBytes = 0;
    // (refused after an attempt of an outcome unknown too: the outcome unknown, the fence there)
    const fenced = (out instanceof RefusedError ? out.reason : out instanceof OutcomeUnknownError ? out.refused : undefined) === "rejected";
    const newest = fenced ? await this.#c.newest(this.stream, this.writer) : 0n;
    this.#epoch = nextEpoch(epochNow(), this.#epoch, newest);
    this.#next = 0n;
    throw out as Leader0Error;
  }
}
