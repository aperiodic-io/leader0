// The TypeScript client against the shared golden corpus (clients/fixtures): every batch format
// reads as the nodes read it, today's encoder writes the bytes Rust, Go and C write, frames and
// control requests are byte for byte Rust's, answers read, and xxh3 routes as every SDK routes.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";

import { crc32c } from "../src/crc32c.ts";
import { Codec, Cursor, ProtocolError, dedupKey, decodeBatch, encodeBatch, xxh3_64 } from "../src/index.ts";
import { parseJson, type JsonObject, type JsonValue } from "../src/json.ts";
import {
  K,
  ctlCommit,
  ctlCursorAt,
  ctlHello,
  ctlPosition,
  ctlReadCursor,
  ctlStream,
  cursorFromJson,
  decodeOwner,
  encodeFrame,
  frameHeader,
  jsonBytes,
  splitAcks,
  takeBatches,
} from "../src/wire.ts";
import { clientsDir, fromHex, toHex } from "./helpers.ts";

const fixtures = new URL("fixtures/", clientsDir);
const fixture = (name: string): JsonObject => parseJson(readFileSync(new URL(name, fixtures), "utf8")) as JsonObject;
const enc = new TextEncoder();

test("batch.json: every format and version a node has written reads as its entry says", () => {
  const corpus = fixture("batch.json");
  const names = Object.keys(corpus);
  assert.ok(names.length >= 6);
  for (const name of names) {
    const e = corpus[name] as JsonObject;
    const r = e.reads as JsonObject;
    const b = fromHex(e.hex as string);
    const got = decodeBatch(b);
    assert.equal(got.stream, r.stream, name);
    assert.equal(got.writer, r.writer, name);
    assert.equal(got.epoch, r.epoch, name);
    assert.equal(got.firstSeq, r.first_seq, name);
    assert.equal(BigInt(got.count), r.count, name);
    const want = r.events as [bigint, bigint, string, string][];
    assert.equal(got.events.length, want.length, name);
    want.forEach(([seq, t, key, payload], k) => {
      const g = got.events[k];
      assert.equal(g.seq, seq, name);
      assert.equal(g.timeUs, t, name);
      assert.equal(toHex(g.key), key, name);
      assert.equal(toHex(g.payload), payload, name);
      assert.equal(g.stream, got.stream);
      assert.equal(g.writer, got.writer);
      assert.equal(g.epoch, got.epoch);
    });
    // today's encoder writes PCB4 exactly: an entry's bytes from its reading
    if (name === "PCB4") {
      const again = encodeBatch(got.stream, got.writer, got.epoch, got.firstSeq, got.events, Codec.None);
      assert.equal(toHex(again), e.hex);
    }
  }
});

test("a batch of an earlier format is refused by name, not as damage", () => {
  for (const [magic, said] of [
    ["PCB1", "batch format 1: this version reads format 4"],
    ["PCB2", "batch format 2: this version reads format 4"],
    ["PCZ2", "batch format 2: this version reads format 4"],
    ["PCZ3", "batch format 2: this version reads format 4"],
    ["PCB3", "batch format 3: this version reads format 4"],
    ["PCZ4", "batch format 3: this version reads format 4"],
    ["PCZ5", "batch format 3: this version reads format 4"],
    ["PCB9", 'bad batch magic "PCB9"'],
  ]) {
    const b = encodeBatch(STREAM, WRITER, EPOCH, 42n, small, Codec.None).slice();
    b.set(enc.encode(magic));
    new DataView(b.buffer).setUint32(b.length - 4, crc32c(b, 0, b.length - 4), true);
    assert.throws(() => decodeBatch(b), { message: `leader0: ${said}` });
  }
});

// the inputs crates/cluster/tests/go_fixtures.rs encodes
const STREAM = "raw.trades.x";
const WRITER = "producer-a";
const EPOCH = 1700000000123456789n;
const small = [
  { timeUs: 1700000000000001n, key: enc.encode("trade-1"), payload: enc.encode("t1") },
  { timeUs: 2n, payload: new Uint8Array() },
  { timeUs: 3n, key: enc.encode("k"), payload: enc.encode("hello") },
];

test("wire.json: frames, batches and control requests byte for byte; answers read", () => {
  const g = fixture("wire.json");
  // a batch's bytes are its identity: a retry is byte-identical, and the node parses Rust's layout
  const batch = encodeBatch(STREAM, WRITER, EPOCH, 42n, small, Codec.None);
  assert.equal(toHex(batch), g.pcb2);

  // frames: an Append (u8 copies | batch), an AppendMany (u32 len | append, each)
  const append = encodeFrame(K.Append, 7, Uint8Array.of(2, ...batch));
  assert.equal(toHex(append), g.append_frame);
  const pcz = fromHex(g.pcz2 as string);
  const many = new Uint8Array(8 + 2 + batch.length + pcz.length);
  const dv = new DataView(many.buffer);
  dv.setUint32(0, 1 + batch.length, true);
  many[4] = 2;
  many.set(batch, 5);
  dv.setUint32(5 + batch.length, 1 + pcz.length, true);
  many[9 + batch.length] = 1;
  many.set(pcz, 10 + batch.length);
  const frame = encodeFrame(K.AppendMany, 8, many);
  assert.equal(toHex(frame), g.append_many_frame);
  assert.deepEqual(frameHeader(frame), { kind: K.AppendMany, id: 8, bodyLen: frame.length - 13 });
  assert.throws(() => frameHeader(Uint8Array.of(8, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0)), ProtocolError);
  assert.throws(() => frameHeader(Uint8Array.of(10, 0, 0, 0x10, 0, 0, 0, 0, 0, 0, 0, 0, 0)), ProtocolError);

  // acks: one for each append, else refused, by node id and in the layout before peer protocol 12
  for (const [name, byId] of [["append_many_acks", 0x80], ["append_many_acks_11", 0]] as const) {
    const all = fromHex(g[name] as string);
    const acks = splitAcks(all, 2);
    assert.deepEqual([acks[0][0], acks[0][1], acks[1][0], acks[1][1]], [byId, 2, byId | 3, 1]);
    assert.deepEqual([acks[0].length, acks[1].length], [all.length / 2, all.length / 2]);
    assert.throws(() => splitAcks(all, 3), ProtocolError);
    assert.throws(() => splitAcks(all, 1), ProtocolError);
  }

  // control requests, byte for byte
  const c = new Cursor();
  c.set("producer-a", 7n, 3n);
  c.set("b", 1n, 0n);
  const ctl = g.controls as JsonObject;
  const dec = new TextDecoder();
  assert.equal(dec.decode(ctlCommit("g", "s", c, 0n)), ctl.commit);
  assert.equal(dec.decode(ctlCursorAt("s", 18446744073709551615n)), ctl.cursor_at);
  assert.equal(dec.decode(ctlStream("latest", "s")), ctl.latest);
  assert.equal(dec.decode(ctlPosition("g", "s")), ctl.position);
  assert.equal(dec.decode(ctlReadCursor("s", c, 1024, false)), ctl.read_cursor);
  assert.equal(dec.decode(ctlReadCursor("s", new Cursor(), 1, false)), ctl.read_cursor_empty);
  assert.equal(dec.decode(ctlReadCursor("s", new Cursor(), 1, true)), ctl.read_cursor_timed);
  assert.equal(dec.decode(ctlHello("tok")), g.hello);

  // answers
  const resp = g.responses as JsonObject;
  const cur = cursorFromJson((parseJson(resp.cursor as string) as JsonObject).cursor);
  assert.equal(cur.size, 2);
  assert.equal(cur.get("producer-a", 7n), 3n);
  assert.equal(cur.get("b", 1n), 0n);
  assert.equal((parseJson(resp.no_cursor as string) as JsonObject).cursor, null);
  const latest = parseJson(resp.latest as string) as JsonObject;
  const entry = (latest.entries as JsonValue[][])[0];
  assert.deepEqual([...jsonBytes(entry[0])], [107, 49]);
  assert.deepEqual([...jsonBytes(entry[1])], [118, 255]);
  const order = (latest.order as JsonValue[][])[0];
  assert.equal(order[0], 18446744073709551615n);
  assert.equal(order[1], "w ");
  assert.equal(latest.floor, 9n);

  // a read's answer with its batches' node times: refused cut short
  const timed = fromHex(g.timed_batches as string);
  assert.equal(takeBatches(timed, true, new Cursor()).batches, 2);
  for (let cut = 0; cut < timed.length; cut++) {
    assert.throws(() => takeBatches(timed.subarray(0, cut), true, new Cursor()), ProtocolError, `cut at ${cut}`);
  }

  // xxh3, as Rust and Go route and key by
  const x = g.xxh3 as JsonObject[];
  assert.ok(x.length > 5);
  for (const v of x) assert.equal(xxh3_64(fromHex(v.in as string)), BigInt(v.hash as string), `xxh3 of ${v.in}`);
  assert.equal(toHex(dedupKey(new Uint8Array(2000).fill(7))), g.dedup_long);
  assert.deepEqual(dedupKey("trade-1"), enc.encode("trade-1"));
  assert.equal(dedupKey(new Uint8Array()).length, 0);

  // the broker's dropped events are skipped, their neighbours keep their sequences
  for (const [name, first] of [
    ["pcb2_dropped", 42n],
    ["pcz2_dropped", 0n],
    ["pcz3_dropped", 0n],
  ] as const) {
    const bt = decodeBatch(fromHex(g[name] as string));
    assert.equal(bt.events.length, 2, name);
    assert.equal(bt.events[0].seq, first);
    assert.equal(bt.events[1].seq, first + 2n);
    assert.equal(bt.firstSeq + BigInt(bt.count), first + 3n);
  }
  // lz4 and zstd blocks of matches
  for (const name of ["pcz2_matches", "pcz3_matches"]) {
    const bt = decodeBatch(fromHex(g[name] as string));
    assert.equal(bt.events.length, 3, name);
    bt.events.forEach((e, i) => {
      assert.equal(e.timeUs, 10n + BigInt(i));
      assert.equal(e.payload.length, 120);
      e.payload.forEach((p, k) => assert.equal(p, "abc".charCodeAt(k % 3)));
    });
  }
  // zstd blocks libzstd takes and every reader refuses: one standard frame of its length only
  const odd = g.pcz3_odd as JsonObject;
  assert.equal(Object.keys(odd).length, 6);
  for (const [name, hex] of Object.entries(odd)) {
    assert.throws(() => decodeBatch(fromHex(hex as string)), ProtocolError, name);
  }
  // every flipped bit of a batch is refused
  for (let i = 0; i < batch.length; i++) {
    const v = batch.slice();
    v[i] ^= 0x40;
    assert.throws(() => decodeBatch(v), ProtocolError, `flipped at ${i}`);
  }
});

test("go_zstd.json: the Go producer's PCZ7 batches (klauspost's zstd) read here as in Rust", () => {
  for (const [name, hex] of Object.entries(fixture("go_zstd.json"))) {
    const b = decodeBatch(fromHex(hex as string));
    assert.equal(b.stream, STREAM, name);
  }
});

test("today's zstd and lz4 encoders write batches every reader takes", () => {
  for (const codec of [Codec.Zstd, Codec.Lz4]) {
    const b = encodeBatch(STREAM, WRITER, EPOCH, 42n, small, codec);
    assert.equal(new TextDecoder().decode(b.subarray(0, 4)), codec === Codec.Zstd ? "PCZ7" : "PCZ6");
    const got = decodeBatch(b);
    assert.deepEqual(
      got.events.map((e) => [e.seq, e.timeUs, toHex(e.key), toHex(e.payload)]),
      small.map((e, i) => [42n + BigInt(i), e.timeUs, toHex(e.key ?? new Uint8Array()), toHex(e.payload)]),
    );
  }
});

test("conformance/damaged.json: every damaged batch, frame and answer is refused with a ProtocolError", () => {
  const d = JSON.parse(readFileSync(new URL("conformance/damaged.json", clientsDir), "utf8")) as {
    entries: { name: string; kind: string; n?: number; hex: string }[];
  };
  assert.ok(d.entries.length > 50);
  for (const e of d.entries) {
    const b = fromHex(e.hex);
    const decode: Record<string, () => unknown> = {
      batch: () => decodeBatch(b),
      batches: () => takeBatches(b, false, new Cursor()),
      timed_batches: () => takeBatches(b, true, new Cursor()),
      frame_header: () => frameHeader(b),
      acks: () => splitAcks(b, e.n!),
      owner: () => decodeOwner(b),
    };
    assert.ok(decode[e.kind], `a kind no test reads: ${e.kind}`);
    assert.throws(decode[e.kind], ProtocolError, e.name);
  }
});
