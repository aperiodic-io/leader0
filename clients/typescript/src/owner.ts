// Owned streams (the Go SDK's owned.go, the Rust SDK's owned.rs, the C client's l0_owner): one
// owner a stream numbers its events densely, and one that takes over fences the one before. The
// owner runs on a node: each operation is one Owner frame (kind 19) to the node that runs it,
// which runs the owned protocol with the stream's nodes (crates/models/src/owner_rpc.rs).

import { utf8 } from "./bytes.ts";
import type { Client } from "./client.ts";
import {
  ClosedError,
  InvalidArgumentError,
  OutcomeUnknownError,
  OwnerAnswerError,
  ReclaimError,
  ProtocolError,
  RefusedError,
  notSent,
} from "./errors.ts";
import { type JsonObject, asU64, isObject, jstr, parseJson, stringify } from "./json.ts";
import { Codec, type Event, K, MAX_NAME, decodeBatch, decodeOwner, encodeBatch, ownerRequest } from "./wire.ts";

/** The writer of an owned stream's logs (proto's OWNER): one log an owner epoch. */
export const OWNER_WRITER = "__owner";

/** An event an owner appends: its time (µs) and payload. */
export interface OwnedEvent {
  timeUs: bigint | number;
  payload: Uint8Array | string;
}

/**
 * One owner request to node `node` (or, if it cannot be dialled, sent nothing, the next): its
 * answer's head and tail; a refusal thrown: RefusedError at a majority (fenced, deleted,
 * malformed), OutcomeUnknownError for "unknown", OwnerAnswerError for any other code.
 */
async function ownerCall(c: Client, node: number, head: string, tail?: Uint8Array): Promise<{ node: number; head: JsonObject; tail: Uint8Array }> {
  const body = ownerRequest(head, tail);
  let last: unknown;
  for (let k = 0; k < c.size; k++) {
    const i = (node + k) % c.size;
    let f;
    try {
      f = await c.call(i, K.Owner, body);
    } catch (e) {
      last = e;
      // (one not dialled was sent nothing: the next holds no owner of it, and says whether a
      // newer claim fenced it, or to claim again; nothing is stored)
      if (notSent(e)) continue;
      throw e;
    }
    if (f.kind !== K.Owner) throw new ProtocolError(`leader0: an owner's answer that does not read (frame kind ${f.kind})`);
    const { head: h, tail: t } = decodeOwner(f.body);
    const d = parseJson(h);
    if (!isObject(d) || typeof d.is !== "string") throw new ProtocolError("leader0: an owner's answer without what it is");
    if (d.is === "refused") {
      const code = typeof d.code === "string" ? d.code : "";
      const at = asU64(d.at) ?? 0n;
      const why = `leader0: ${code}: ${typeof d.why === "string" ? d.why : ""}`;
      if (code === "fenced" || code === "deleted" || code === "malformed") throw new RefusedError(why, code, code === "malformed" ? undefined : at);
      if (code === "unknown") throw new OutcomeUnknownError(why);
      const text = typeof d.why === "string" ? d.why : "";
      throw code === "reclaim" ? new ReclaimError(code, at, text) : new OwnerAnswerError(code, at, text);
    }
    return { node: i, head: d, tail: t };
  }
  throw last;
}

const ownerHead = (op: string, stream: string, epoch: bigint, rest = ""): string =>
  `{"op":${jstr(op)},"stream":${jstr(stream)},"epoch":${epoch}${rest}}`;

/**
 * The fence `e` names, if it is a Fenced refusal at or above `epoch`, the epoch claimed (a node
 * refuses a claim exactly when epoch <= its fence, so every answer to a claim is). A fence below
 * (a node does not say it) is not claimed past (the Rust SDK's fenced_above).
 */
export function fencedAbove(e: unknown, epoch: bigint): bigint | undefined {
  return e instanceof RefusedError && e.reason === "fenced" && e.epoch !== undefined && e.epoch >= epoch ? e.epoch : undefined;
}

/** An owned stream's owner at one epoch, on the node that runs it. Not for concurrent use. */
export class Owner {
  readonly stream: string;
  readonly epoch: bigint;
  readonly #c: Client;
  readonly #node: number;
  #len: bigint;
  #ckpt: bigint | undefined;
  /** an append's outcome is unknown: no other until it is taken over again */
  #poisoned = false;

  private constructor(c: Client, node: number, stream: string, epoch: bigint, len: bigint, ckpt: bigint | undefined) {
    this.#c = c;
    this.#node = node;
    this.stream = stream;
    this.epoch = epoch;
    this.#len = len;
    this.#ckpt = ckpt;
  }

  /** @internal Takes the stream over at `epoch`, above every owner before it: a majority of its nodes promise. */
  static async takeover(c: Client, stream: string, epoch: bigint): Promise<Owner> {
    const n = utf8(stream).length;
    if (n === 0 || n > MAX_NAME) throw new InvalidArgumentError("leader0: a stream name must be 1..255 bytes");
    const { node, head } = await ownerCall(c, c.preferred(stream), ownerHead("claim", stream, epoch));
    const len = asU64(head.len);
    const ck = head.ckpt === null || head.ckpt === undefined ? undefined : asU64(head.ckpt);
    if (head.is !== "claimed" || len === undefined || (head.ckpt !== null && head.ckpt !== undefined && ck === undefined)) {
      throw new ProtocolError(`leader0: unexpected ${String(head.is)} answer to a claim`);
    }
    return new Owner(c, node, stream, epoch, len, ck);
  }

  /** The sequence number the next event takes: every one below it is acknowledged. */
  get len(): bigint {
    return this.#len;
  }

  /** The latest checkpoint's sequence number the owner knows, or undefined if none. */
  get checkpointSeq(): bigint | undefined {
    return this.#ckpt;
  }

  /**
   * Appends events at the next sequence numbers: the first's, once a majority of the stream's
   * nodes hold the log through it. RefusedError: refused (fenced, deleted), nothing stored.
   * OutcomeUnknownError: its node took it and did not answer, or answered unknown; the owner
   * takes no other until taken over again (and read). NotSentError: no node could be dialled.
   */
  append(events: readonly OwnedEvent[]): Promise<bigint> {
    return this.#append(events, false);
  }

  async #append(events: readonly OwnedEvent[], ckpt: boolean): Promise<bigint> {
    if (this.#poisoned) throw new OutcomeUnknownError("leader0: an earlier append's outcome is unknown: take over again");
    for (const e of events) if ("key" in e && (e as { key?: unknown }).key) throw new InvalidArgumentError("leader0: an owned event has no key");
    const b = encodeBatch(this.stream, OWNER_WRITER, this.epoch, this.#len, events, Codec.None);
    // (the number it expects: a batch sent again after a lost answer is stored there or not at
    // all, crates/models/src/owner_rpc.rs rule expect_seq)
    const head = ownerHead("append", this.stream, this.epoch, `,"expect":${this.#len},"ckpt":${ckpt}`);
    let r;
    this.#poisoned = true;
    try {
      r = await ownerCall(this.#c, this.#node, head, b);
    } catch (e) {
      // refused: nothing stored, and the claim is over; sent nothing: nothing stored
      if (e instanceof RefusedError || e instanceof OwnerAnswerError || e instanceof ClosedError || notSent(e)) {
        this.#poisoned = false;
        throw e;
      }
      if (e instanceof OutcomeUnknownError) throw e;
      // (taken and not answered: Rust's Error::outcome_unknown, darkfiber#965)
      throw new OutcomeUnknownError(`leader0: an owner's append its node took and did not answer: ${(e as Error).message}`, { cause: e });
    }
    const seq = asU64(r.head.seq);
    if (r.head.is !== "stored" || seq === undefined) {
      throw new ProtocolError(`leader0: unexpected ${String(r.head.is)} answer to an owner's append`);
    }
    this.#len = seq + BigInt(events.length);
    this.#poisoned = false;
    if (ckpt) this.#ckpt = seq;
    return seq;
  }

  /** Appends a checkpoint of `state` (JSON text): once acknowledged the stream's latest, handed to the next owner. Its sequence number. */
  async checkpoint(timeUs: bigint | number, state: string): Promise<bigint> {
    try {
      parseJson(state);
    } catch {
      throw new InvalidArgumentError("leader0: a checkpoint's state must be JSON");
    }
    return this.#append([{ timeUs, payload: `{"type":"checkpoint","state":${state}}` }], true);
  }

  /** Appends a handoff to `to` with `note` (advisory: it fences no one). Its sequence number. */
  handoff(timeUs: bigint | number, to: string, note: string): Promise<bigint> {
    return this.#append([{ timeUs, payload: `{"type":"handoff","from":${this.epoch},"to":${jstr(to)},"note":${jstr(note)}}` }], false);
  }

  /** The log's events from sequence number `from`, about maxBytes of them at most. */
  async read(from: bigint | number, maxBytes = 1 << 20): Promise<Event[]> {
    const r = await ownerCall(this.#c, this.#node, ownerHead("read", this.stream, this.epoch, `,"from":${BigInt(from)},"max_bytes":${maxBytes}`));
    if (r.head.is !== "events") throw new ProtocolError("leader0: unexpected answer to an owner's read");
    // (one batch, raw: crates/node/src/owner.rs)
    return r.tail.length ? decodeBatch(r.tail).events : [];
  }

  /**
   * Tells every node what the owner knows acknowledged (best effort, half a second at most): a
   * reader of each node that answered then reads through its last append.
   */
  async told(): Promise<void> {
    await ownerCall(this.#c, this.#node, ownerHead("current", this.stream, this.epoch, `,"told":true`));
  }

  async #control(): Promise<JsonObject> {
    const r = await ownerCall(this.#c, this.#node, ownerHead("control", this.stream, this.epoch));
    if (r.head.is !== "control") throw new ProtocolError("leader0: unexpected answer to an owner's control");
    return r.head;
  }

  /** The latest checkpoint: its number and state (JSON text), or null if none. */
  async readCheckpoint(): Promise<{ seq: bigint; state: string } | null> {
    const ck = (await this.#control()).ckpt;
    if (ck === null || ck === undefined) return null;
    const seq = Array.isArray(ck) && ck.length === 2 ? asU64(ck[0]) : undefined;
    if (seq === undefined || !Array.isArray(ck)) throw new ProtocolError("leader0: a bad checkpoint");
    return { seq, state: stringify(ck[1]) };
  }

  /** The stream's last event if a handoff: its number, the epoch it is from, to whom and its note; or null. */
  async lastHandoff(): Promise<{ seq: bigint; from: bigint; to: string; note: string } | null> {
    const h = (await this.#control()).handoff;
    if (h === null || h === undefined) return null;
    if (Array.isArray(h) && h.length === 4) {
      const seq = asU64(h[0]);
      const from = asU64(h[1]);
      if (seq !== undefined && from !== undefined && typeof h[2] === "string" && typeof h[3] === "string") {
        return { seq, from, to: h[2], note: h[3] };
      }
    }
    throw new ProtocolError("leader0: a bad handoff");
  }
}

