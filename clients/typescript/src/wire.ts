// Leader0's native wire formats (leader0's crates/wire/src/proto.rs; the Go SDK's wire.go, the
// C client's wire.c):
//
//   frame := u32 len | u8 kind | u64 req_id | body           (len covers kind..body)
//   batch := "PCB4" | u16 len | stream | u16 len | writer | u64 epoch | u64 first_seq
//          | u32 count | u64 ident | count * (u64 time | u16 key_len | u32 payload_len | key | payload)
//          | u32 crc32c(everything before)
//   PCZ6:  header as PCB4 | u32 raw_len | count * (u64 time | u16 key_len | u32 payload_len | key)
//          | u32 block_len | lz4 block of every payload | u32 crc32c
//   PCZ7:  PCZ6 with the block one zstd frame
//   An event dropped as a duplicate keeps its key: in a PCB4, payload_len 2^32-1 and no payload;
//   in a compressed batch, payload_len's top bit set, its bytes still in the block.
//   The formats before (PCB1 to PCB3, PCZ2 to PCZ5) are refused, naming their version.
//
// All integers are little-endian. Every length read is the sender's claim: it is checked
// against the bytes there before anything is sized from it. Control requests and answers are
// JSON, written byte for byte as serde writes leader0's Control.

import { Writer, asBytes, compare, fromUtf8, u64, utf8, view } from "./bytes.ts";
import { crc32c } from "./crc32c.ts";
import { Cursor } from "./cursor.ts";
import { InvalidArgumentError, ProtocolError } from "./errors.ts";
import { type JsonValue, asU64, isObject, jstr } from "./json.ts";
import { lz4Decode, lz4Encode } from "./lz4.ts";
import { MAX_KEY } from "./xxh3.ts";
import { zstdDecode, zstdEncode } from "./zstd.ts";

/** Frame kinds (proto.rs, Kind). */
export const K = {
  Hello: 1,
  Append: 2,
  Ack: 4,
  Control: 5,
  ControlResp: 6,
  Error: 7,
  Batches: 8,
  Subscribe: 9,
  Push: 10,
  SubscribeMany: 12,
  AppendMany: 14,
  TimedBatches: 17,
  Owner: 19,
} as const;

/** The peer protocol this client speaks, and the oldest it takes (the Go SDK's, wire.go). */
export const PEER_PROTOCOL = 21;
export const OLDEST_PEER_PROTOCOL = 18;
export const MAX_FRAME_BYTES = 16 << 20;
export const MAX_BATCH_BYTES = 8 << 20;
export const MAX_EVENTS = 65536;
export const MAX_NAME = 255;
export const MAX_PARTS_PER_FRAME = 4096;
export const MAX_CURSOR_LOGS = 4096;
const TOMBSTONE = 0xffffffff; // PCB4: a dropped event
const DROPPED = 0x80000000; // PCZ6, PCZ7: a dropped event's payload length flag

/** How a batch's payloads are compressed: none (PCB4), LZ4 (PCZ6) or zstd (PCZ7). */
export const Codec = { None: 0, Lz4: 1, Zstd: 2 } as const;
export type Codec = (typeof Codec)[keyof typeof Codec];

/** An event to append: its time (µs), its key (a dedup key, or a compacted stream's key) and payload. */
export interface EventIn {
  timeUs: bigint | number;
  key?: Uint8Array | string;
  payload: Uint8Array | string;
}

/** An event read. */
export interface Event {
  stream: string;
  writer: string;
  epoch: bigint;
  seq: bigint;
  timeUs: bigint;
  key: Uint8Array;
  payload: Uint8Array;
}

/** A batch read from bytes. */
export interface Batch {
  stream: string;
  writer: string;
  epoch: bigint;
  firstSeq: bigint;
  /** its events, those dropped included: it ends at firstSeq + count */
  count: number;
  /** those not dropped */
  events: Event[];
}

// ---- frames ----

export function encodeFrame(kind: number, id: number, body: Uint8Array): Uint8Array {
  const out = new Uint8Array(13 + body.length);
  const v = view(out);
  v.setUint32(0, 9 + body.length, true);
  out[4] = kind;
  v.setBigUint64(5, BigInt(id), true);
  out.set(body, 13);
  return out;
}

/** A frame's 13-byte header: its length (9 + body) refused outside 9..MAX_FRAME_BYTES. */
export function frameHeader(h: Uint8Array): { kind: number; id: number; bodyLen: number } {
  const v = view(h);
  const n = v.getUint32(0, true);
  if (n < 9 || n > MAX_FRAME_BYTES) throw new ProtocolError(`leader0: bad frame length ${n}`);
  return { kind: h[4], id: Number(v.getBigUint64(5, true)), bodyLen: n - 9 };
}

/** Set in the first byte of an ack that names its nodes by id (peer protocol 12); the rest of that byte is its status. */
export const ACK_BY_ID = 0x80;

/**
 * The length of the ack `b` begins with, or -1 if it begins with none (the node's `ack_len`): u8
 * status | u8 copies, then from a node before peer protocol 12 a bit for each node below 32 and
 * the batch's CRC (10 bytes in all), else the CRC, a u16 count and as many u32 node ids, in
 * ascending order.
 */
export function ackLen(b: Uint8Array): number {
  if (b.length < 8 || (b[0] & ~ACK_BY_ID) > 4) return -1;
  if ((b[0] & ACK_BY_ID) === 0) return b.length >= 10 ? 10 : -1;
  const v = view(b);
  const end = 8 + 4 * v.getUint16(6, true);
  if (end > b.length) return -1;
  for (let at = 12; at < end; at += 4) if (v.getUint32(at - 4, true) >= v.getUint32(at, true)) return -1;
  return end;
}

/** An AppendMany's answer split into its n acks, of either layout, refused unless one for each. */
export function splitAcks(body: Uint8Array, n: number): Uint8Array[] {
  const acks: Uint8Array[] = [];
  let rest = body;
  for (let len; acks.length < n && (len = ackLen(rest)) > 0; rest = rest.subarray(len)) acks.push(rest.subarray(0, len));
  if (acks.length !== n || rest.length !== 0) throw new ProtocolError(`leader0: ${body.length} bytes of acks for ${n} appends`);
  return acks;
}

/** An AppendMany body: repeated (u32 len | append), each an Append body (u8 copies | batch). */
export function encodeAppendMany(appends: Uint8Array[]): Uint8Array {
  const w = new Writer(appends.reduce((n, a) => n + 4 + a.length, 0));
  for (const a of appends) w.u32(a.length).bytes(a);
  return w.done();
}

// ---- batches ----

const nameBytes = (s: string, what: string): Uint8Array => {
  const b = utf8(s);
  if (b.length === 0 || b.length > MAX_NAME) {
    throw new InvalidArgumentError(`leader0: a ${what} name must be 1..255 bytes: ${JSON.stringify(s)}`);
  }
  return b;
};

/** A batch's bytes as every SDK writes them: its identity is (stream, writer, epoch, firstSeq). */
export function encodeBatch(
  stream: string,
  writer: string,
  epoch: bigint | number,
  firstSeq: bigint | number,
  events: readonly EventIn[],
  codec: Codec = Codec.None,
): Uint8Array {
  const sb = nameBytes(stream, "stream");
  const wb = nameBytes(writer, "writer");
  const e = u64(epoch, "epoch");
  const first = u64(firstSeq, "firstSeq");
  const n = events.length;
  if (n === 0 || n > MAX_EVENTS) throw new InvalidArgumentError(`leader0: ${n} events in a batch`);
  if (first + BigInt(n) > 0xffffffffffffffffn) throw new InvalidArgumentError("leader0: sequence overflow");
  if (codec !== Codec.None && codec !== Codec.Lz4 && codec !== Codec.Zstd) {
    throw new InvalidArgumentError(`leader0: no codec ${String(codec)}`);
  }
  const keys = events.map((ev) => asBytes(ev.key));
  const payloads = events.map((ev) => asBytes(ev.payload));
  const times = events.map((ev) => u64(ev.timeUs, "timeUs"));
  let total = 0;
  for (let i = 0; i < n; i++) {
    if (keys[i].length > MAX_KEY) throw new InvalidArgumentError("leader0: a key of more than 1024 bytes");
    if (payloads[i].length >= DROPPED) throw new InvalidArgumentError("leader0: a payload too long");
    total += payloads[i].length;
    if (total > 4 * MAX_BATCH_BYTES) throw new InvalidArgumentError("leader0: batch too large");
  }
  const z = codec !== Codec.None;
  let block: Uint8Array | undefined;
  if (z) {
    const raw = new Uint8Array(total);
    let at = 0;
    for (const p of payloads) {
      raw.set(p, at);
      at += p.length;
    }
    block = codec === Codec.Zstd ? zstdEncode(raw) : lz4Encode(raw);
  }
  let size = 4 + 2 + sb.length + 2 + wb.length + 8 + 8 + 4 + 8 + 4;
  for (const k of keys) size += 14 + k.length;
  size += block ? 8 + block.length : total;
  if (size > MAX_BATCH_BYTES) throw new InvalidArgumentError(`leader0: batch too large (${size} bytes)`);
  const w = new Writer(size);
  w.bytes(utf8(codec === Codec.Zstd ? "PCZ7" : codec === Codec.Lz4 ? "PCZ6" : "PCB4"));
  w.u16(sb.length).bytes(sb).u16(wb.length).bytes(wb);
  w.u64(e).u64(first).u32(n).u64(0n); // ident 0: the batch is its own identity
  if (block) w.u32(total);
  for (let i = 0; i < n; i++) {
    w.u64(times[i]).u16(keys[i].length).u32(payloads[i].length).bytes(keys[i]);
    if (!block) w.bytes(payloads[i]);
  }
  if (block) w.u32(block.length).bytes(block);
  w.u32(crc32c(w.buf, 0, w.len));
  return w.done();
}

/** Takes little-endian fields off bytes; a short read throws. */
class Reader {
  at: number;
  readonly b: Uint8Array;
  readonly end: number;
  readonly v: DataView;
  constructor(b: Uint8Array, from: number, end: number) {
    this.b = b;
    this.at = from;
    this.end = end;
    this.v = view(b);
  }
  take(n: number): Uint8Array {
    if (n > this.end - this.at) throw new ProtocolError("leader0: truncated batch");
    const s = this.b.subarray(this.at, this.at + n);
    this.at += n;
    return s;
  }
  u16(): number {
    return this.v.getUint16(this.need(2), true);
  }
  u32(): number {
    return this.v.getUint32(this.need(4), true);
  }
  u64(): bigint {
    return this.v.getBigUint64(this.need(8), true);
  }
  private need(n: number): number {
    if (n > this.end - this.at) throw new ProtocolError("leader0: truncated batch");
    const at = this.at;
    this.at += n;
    return at;
  }
  get left(): number {
    return this.end - this.at;
  }
}

const name = (b: Uint8Array): string => {
  try {
    return fromUtf8(b);
  } catch {
    throw new ProtocolError("leader0: a name that is not UTF-8");
  }
};

/** The format of each magic before 4's. */
const OLD_FORMATS = new Map([
  ["PCB1", 1],
  ["PCB2", 2],
  ["PCZ2", 2],
  ["PCZ3", 2],
  ["PCB3", 3],
  ["PCZ4", 3],
  ["PCZ5", 3],
]);

/**
 * Reads batch b: its header and its events, without dropped ones and those before `pos`'s
 * position of its log (none: all). Checksum and every bound checked.
 */
function readBatch(b: Uint8Array, pos?: Cursor): Batch {
  const len = b.length;
  if (len < 32 || len > MAX_BATCH_BYTES) throw new ProtocolError("leader0: bad batch length");
  const bl = len - 4;
  if (crc32c(b, 0, bl) !== view(b).getUint32(bl, true)) throw new ProtocolError("leader0: batch checksum mismatch");
  const m = String.fromCharCode(b[0], b[1], b[2], b[3]);
  const old = OLD_FORMATS.get(m);
  if (old) throw new ProtocolError(`leader0: batch format ${old}: this version reads format 4`);
  const zst = m === "PCZ7";
  const z = zst || m === "PCZ6";
  if (!z && m !== "PCB4") throw new ProtocolError(`leader0: bad batch magic ${JSON.stringify(m)}`);
  const r = new Reader(b, 4, bl);
  const streamB = r.take(r.u16());
  const writerB = r.take(r.u16());
  const epoch = r.u64();
  const first = r.u64();
  const count = r.u32();
  r.u64(); // ident
  // (refused before anything is sized from count)
  if (
    streamB.length === 0 ||
    writerB.length === 0 ||
    streamB.length > MAX_NAME ||
    writerB.length > MAX_NAME ||
    count === 0 ||
    count > MAX_EVENTS ||
    first + BigInt(count) > 0xffffffffffffffffn
  ) {
    throw new ProtocolError("leader0: bad batch header");
  }
  const stream = name(streamB);
  const writer = name(writerB);
  const from = pos?.get(writer, epoch) ?? 0n;
  const events: Event[] = [];
  const push = (i: number, t: bigint, key: Uint8Array, payload: Uint8Array): void => {
    const seq = first + BigInt(i);
    if (seq >= from) events.push({ stream, writer, epoch, seq, timeUs: t, key, payload });
  };
  if (!z) {
    for (let i = 0; i < count; i++) {
      const t = r.u64();
      const k = r.u16();
      const n = r.u32();
      const key = r.take(k).slice();
      if (n === TOMBSTONE) continue;
      const payload = r.take(n).slice();
      push(i, t, key, payload);
    }
    if (r.left !== 0) throw new ProtocolError("leader0: trailing bytes in batch");
    return { stream, writer, epoch, firstSeq: first, count, events };
  }
  const rawLen = r.u32();
  const cols: { t: bigint; key: Uint8Array; n: number; dropped: boolean }[] = [];
  let sum = 0;
  for (let i = 0; i < count; i++) {
    const t = r.u64();
    const k = r.u16();
    const n = r.u32();
    const key = r.take(k);
    const plen = n & 0x7fffffff;
    cols.push({ t, key, n: plen, dropped: n >= DROPPED });
    sum += plen;
  }
  const blockLen = r.u32();
  if (sum !== rawLen || rawLen > 4 * MAX_BATCH_BYTES || blockLen !== r.left) {
    throw new ProtocolError("leader0: bad compressed batch");
  }
  const blk = r.take(blockLen);
  const raw = zst ? zstdDecode(blk, rawLen) : lz4Decode(blk, rawLen);
  if (!raw) throw new ProtocolError("leader0: damaged compressed block");
  let at = 0;
  cols.forEach((c, i) => {
    if (!c.dropped) push(i, c.t, c.key.slice(), raw.slice(at, at + c.n));
    at += c.n;
  });
  return { stream, writer, epoch, firstSeq: first, count, events };
}

/** Reads a batch (PCB4, PCZ6 lz4, PCZ7 zstd), its checksum and every bound checked. */
export function decodeBatch(b: Uint8Array): Batch {
  return readBatch(b);
}

/**
 * The batches of a Batches body (repeated u32 len | batch), or of a TimedBatches body (u32 n |
 * n u64 times | the same, one batch for each time and nothing after): each one's events past
 * `skip`'s position, and the cursor moved past each batch. A damaged answer throws and moves
 * nothing.
 */
export function takeBatches(
  body: Uint8Array,
  timed: boolean,
  skip: Cursor,
): { events: Event[]; batches: number; cursor: Cursor } {
  const v = view(body);
  let at = 0;
  let n = body.length;
  if (timed) {
    if (n < 4) throw new ProtocolError("leader0: timed batches without their count");
    const times = v.getUint32(0, true);
    if (times > Math.floor((n - 4) / 8)) throw new ProtocolError("leader0: timed batches cut short");
    let p = 4 + 8 * times;
    for (let i = 0; i < times; i++) {
      if (n - p < 4 || v.getUint32(p, true) > n - p - 4) {
        throw new ProtocolError("leader0: timed batches whose batches are not one for each time");
      }
      p += 4 + v.getUint32(p, true);
    }
    if (p !== n) throw new ProtocolError("leader0: timed batches with bytes after their batches");
    at = 4 + 8 * times;
    n -= at;
  }
  const next = skip.clone();
  const events: Event[] = [];
  let batches = 0;
  while (n >= 4) {
    const len = v.getUint32(at, true);
    if (n - 4 < len) throw new ProtocolError("leader0: a batch cut short");
    const b = readBatch(body.subarray(at + 4, at + 4 + len), next);
    events.push(...b.events);
    const end = b.firstSeq + BigInt(b.count);
    const have = next.get(b.writer, b.epoch);
    if (have === undefined || end > have) next.set(b.writer, b.epoch, end);
    batches++;
    at += 4 + len;
    n -= 4 + len;
  }
  if (n !== 0) throw new ProtocolError("leader0: bytes after the batches");
  return { events, batches, cursor: next };
}

// ---- control requests, byte for byte as serde writes leader0's proto.rs Control ----

const te = new TextEncoder();
const json = (s: string): Uint8Array => te.encode(s);

/** The cursor as JSON: [[writer, epoch, seq], ...]. */
export function cursorJson(c: Cursor): string {
  return `[${c
    .entries()
    .map((e) => `[${jstr(e.writer)},${e.epoch},${e.seq}]`)
    .join(",")}]`;
}

export const ctlHello = (token: string): Uint8Array =>
  json(`{"token":${jstr(token)},"node_id":null,"protocol":${PEER_PROTOCOL}}`);

/** {"op":op,"stream":stream}: latest, nodes, floor, delete. */
export const ctlStream = (op: string, stream: string): Uint8Array =>
  json(`{"op":${jstr(op)},"stream":${jstr(stream)}}`);

export const ctlCursorAt = (stream: string, timeMs: bigint): Uint8Array =>
  json(`{"op":"cursor_at","stream":${jstr(stream)},"time_ms":${timeMs}}`);

export const ctlPosition = (group: string, stream: string): Uint8Array =>
  json(`{"op":"position","group":${jstr(group)},"stream":${jstr(stream)}}`);

export const ctlCommit = (group: string, stream: string, c: Cursor, generation: bigint): Uint8Array =>
  json(
    `{"op":"commit","group":${jstr(group)},"stream":${jstr(stream)},"cursor":${cursorJson(c)}` +
      (generation ? `,"generation":${generation}}` : "}"),
  );

export const ctlReadCursor = (stream: string, c: Cursor, maxBytes: number, times: boolean): Uint8Array =>
  json(
    `{"op":"read_cursor","stream":${jstr(stream)},"cursor":${cursorJson(c)},"max_bytes":${maxBytes}` +
      (times ? `,"times":true}` : "}"),
  );

export const ctlStreams = (prefix: string, after: string, limit: number): Uint8Array =>
  json(`{"op":"streams","prefix":${jstr(prefix)},"after":${jstr(after)},"limit":${limit}}`);

export const ctlSubscribe = (stream: string, c: Cursor): Uint8Array =>
  json(`{"stream":${jstr(stream)},"cursor":${cursorJson(c)}}`);

/** A change of a feed of several streams (SubscribeMany: removes first), each part left out if empty. */
export function ctlSubscribeMany(add: readonly string[], remove: readonly string[]): Uint8Array {
  const parts: string[] = [];
  if (add.length) parts.push(`"add":[${add.map(jstr).join(",")}]`);
  if (remove.length) parts.push(`"remove":[${remove.map(jstr).join(",")}]`);
  return json(`{${parts.join(",")}}`);
}

/** An owner's request (proto's encode_owner): u32 len | its JSON head | tail. */
export function ownerRequest(head: string, tail?: Uint8Array): Uint8Array {
  const h = te.encode(head);
  return new Writer(4 + h.length + (tail?.length ?? 0))
    .u32(h.length)
    .bytes(h)
    .bytes(tail ?? new Uint8Array())
    .done();
}

/** An owner's answer (proto's decode_owner): its JSON head's bytes and its tail, refused if cut short. */
export function decodeOwner(b: Uint8Array): { head: Uint8Array; tail: Uint8Array } {
  if (b.length < 4) throw new ProtocolError("leader0: an owner's frame cut short");
  const n = view(b).getUint32(0, true);
  if (n > b.length - 4) throw new ProtocolError("leader0: an owner's frame cut short");
  return { head: b.subarray(4, 4 + n), tail: b.subarray(4 + n) };
}

// ---- answers ----

/** A cursor from its JSON (an array of [writer, epoch, seq]). */
export function cursorFromJson(v: JsonValue | undefined): Cursor {
  if (!Array.isArray(v)) throw new ProtocolError("leader0: a cursor that is no array");
  const c = new Cursor();
  for (const e of v) {
    const epoch = Array.isArray(e) ? asU64(e[1]) : undefined;
    const seq = Array.isArray(e) ? asU64(e[2]) : undefined;
    if (!Array.isArray(e) || e.length !== 3 || typeof e[0] !== "string" || epoch === undefined || seq === undefined) {
      throw new ProtocolError("leader0: a bad cursor entry");
    }
    c.set(e[0], epoch, seq);
  }
  return c;
}

/** serde's Vec<u8>: an array of numbers 0..255 (a number over 255 is refused, not cut). */
export function jsonBytes(v: JsonValue | undefined): Uint8Array {
  if (!Array.isArray(v)) throw new ProtocolError("leader0: bytes that are no array");
  const out = new Uint8Array(v.length);
  v.forEach((x, i) => {
    if (typeof x !== "bigint" || x < 0n || x > 255n) throw new ProtocolError(`leader0: a byte of ${String(x)}`);
    out[i] = Number(x);
  });
  return out;
}

/** A compacted stream's key and newest value. */
export interface Entry {
  key: Uint8Array;
  value: Uint8Array;
}

/** A value's order on its node: (time, writer, epoch, seq), newest last. */
interface Order {
  time: bigint;
  writer: string;
  epoch: bigint;
  seq: bigint;
}

function orderCmp(a: Order, b: Order): number {
  if (a.time !== b.time) return a.time < b.time ? -1 : 1;
  if (a.writer !== b.writer) return compare(utf8(a.writer), utf8(b.writer)); // (Rust's: by bytes)
  if (a.epoch !== b.epoch) return a.epoch < b.epoch ? -1 : 1;
  if (a.seq !== b.seq) return a.seq < b.seq ? -1 : 1;
  return 0;
}

/**
 * A node's answer to a time: its position; the first sequence it lacks of each log it lacks the one
 * just before that of; and the logs whose batch before either place its retention took.
 */
export interface StartAnswer {
  at: Cursor;
  gaps: Cursor;
  taken: Cursor;
}

/**
 * The start from several nodes' answers to a time (Rust's `start_at`, the StartTime model in
 * crates/models/src/start_time.rs). Per writer log the furthest a node vouches for: all up to its
 * position was sent before that time, or up to the first of the gap that ends there (rules
 * `furthest`, `gaps`); nothing, if retention took the batch before it, logged whenever (rule
 * `taken`). But no less than the least position answered, which an acknowledged batch logged since
 * is at or past, on the node asked that holds it (rule `held`: a gap retention made everywhere never
 * fills).
 */
export function startAt(answers: readonly StartAnswer[]): Cursor {
  const [far, least] = [new Cursor(), new Cursor()];
  const max = (c: Cursor, w: string, e: bigint, seq: bigint) => {
    if (seq >= (c.get(w, e) ?? 0n)) c.set(w, e, seq);
  };
  for (const { at, gaps, taken } of answers) {
    for (const { writer: w, epoch: e, seq } of at) {
      const gap = taken.get(w, e) === undefined ? (gaps.get(w, e) ?? seq) : 0n;
      max(far, w, e, gap < seq ? gap : seq);
      if (seq <= (least.get(w, e) ?? seq)) least.set(w, e, seq);
    }
  }
  for (const { writer: w, epoch: e, seq } of least) max(far, w, e, seq);
  return far;
}

/**
 * Nodes' answers to latest merged (Go's mergeLatest, crates/models/src/latest.rs): each key's
 * newest by the order its node answers with it, the smaller value of two of one order, none below
 * the highest floor among them; an answer without its order (a node before it) is taken alone.
 */
export function mergeLatest(answers: readonly JsonValue[]): Entry[] {
  let use = answers.length;
  for (const a of answers) {
    const e = isObject(a) ? a.entries : undefined;
    const o = isObject(a) ? a.order : undefined;
    if (!Array.isArray(e) || !Array.isArray(o) || o.length !== e.length) use = Math.min(use, 1);
  }
  let floor = 0n;
  for (const a of answers.slice(0, use)) {
    const f = isObject(a) ? a.floor : undefined;
    if (f === undefined || f === null) continue;
    const x = asU64(f);
    if (x === undefined) throw new ProtocolError("leader0: a floor that is no u64");
    if (x > floor) floor = x;
  }
  const all = new Map<string, { e: Entry; o: Order }>();
  for (const a of answers.slice(0, use)) {
    const ents = isObject(a) ? a.entries : undefined;
    if (!Array.isArray(ents)) throw new ProtocolError("leader0: an answer to latest without entries");
    const ord = isObject(a) ? a.order : undefined;
    const ordered = Array.isArray(ord) && ord.length === ents.length;
    ents.forEach((kv, i) => {
      if (!Array.isArray(kv) || kv.length !== 2) throw new ProtocolError("leader0: a bad entry");
      const e = { key: jsonBytes(kv[0]), value: jsonBytes(kv[1]) };
      let o: Order = { time: 0n, writer: "", epoch: 0n, seq: 0n };
      if (ordered) {
        const ov = (ord as JsonValue[])[i];
        const [t, w, ep, s] = Array.isArray(ov) && ov.length === 4 ? ov.map((x) => x) : [];
        const time = asU64(t);
        const epoch = asU64(ep);
        const seq = asU64(s);
        if (time === undefined || typeof w !== "string" || epoch === undefined || seq === undefined) {
          throw new ProtocolError("leader0: a bad order");
        }
        o = { time, writer: w, epoch, seq };
        if (epoch < floor) return; // a deleted value, from a node behind the delete
      }
      const k = Array.from(e.key, (x) => x.toString(16).padStart(2, "0")).join("");
      const have = all.get(k);
      if (!have) {
        all.set(k, { e, o });
        return;
      }
      const c = orderCmp(have.o, o);
      if (c < 0 || (c === 0 && compare(e.value, have.e.value) < 0)) all.set(k, { e, o });
    });
  }
  return [...all.values()].map((x) => x.e).sort((a, b) => compare(a.key, b.key));
}

/**
 * A node's answer to Control::Ends (proto's ControlResp::Ends): the newest epoch of `writer` it
 * takes no batch below (0: none), refused unless the answer is whole: per writer log
 * [writer, epoch, trimmed, end], per writer [writer, epoch] (R18). A gateway's (ControlResp::EndsOf)
 * names the newest of the stream's nodes' in the same field.
 */
export function endsNewest(doc: JsonValue, writer: string): bigint {
  const ends = isObject(doc) && (doc.op === "ends" || doc.op === "ends_of") ? doc.ends : undefined;
  const newest = isObject(doc) ? doc.newest : undefined;
  if (!Array.isArray(ends) || !Array.isArray(newest)) throw new ProtocolError("leader0: an answer to ends that is not one");
  for (const e of ends) {
    if (!Array.isArray(e) || e.length !== 4 || typeof e[0] !== "string" || e.slice(1).some((x) => asU64(x) === undefined)) {
      throw new ProtocolError("leader0: a bad writer log's end");
    }
  }
  let top = 0n;
  for (const n of newest) {
    const [w, x] = Array.isArray(n) && n.length === 2 ? n : [];
    const e = asU64(x);
    if (typeof w !== "string" || e === undefined) throw new ProtocolError("leader0: a bad writer's newest epoch");
    if (w === writer && e > top) top = e;
  }
  return top;
}
