// Every limit at its edge, and every malformed input each decoder must refuse, written to kill
// what mutation testing (StrykerJS) found the other suites let live: a limit's `>` taken for `>=`,
// a bound check of the LZ4 or zstd reader dropped, a JSON rule loosened, an address or a frame
// split across reads mishandled.
import assert from "node:assert/strict";
import * as zlib from "node:zlib";
import { test } from "node:test";

import fc from "fast-check";

import { Cursor, InvalidArgumentError, ProtocolError, decodeBatch, encodeBatch } from "../src/index.ts";
import { parseAddr } from "../src/conn.ts";
import { crc32c } from "../src/crc32c.ts";
import { asU64, parseJson, stringify } from "../src/json.ts";
import { lz4Decode, lz4Encode } from "../src/lz4.ts";
import { Codec, K, cursorFromJson, endsNewest, decodeOwner, encodeAppendMany, encodeFrame, frameHeader, jsonBytes, mergeLatest, takeBatches } from "../src/wire.ts";
import { oneZstdFrame, zstdDecode, zstdEncode } from "../src/zstd.ts";

const ev = (payload: Uint8Array | string, key?: Uint8Array | string) => ({ timeUs: 1n, key, payload });
const recrc = (b: Uint8Array): Uint8Array => {
  const v = b.slice();
  new DataView(v.buffer).setUint32(v.length - 4, crc32c(v, 0, v.length - 4), true);
  return v;
};

test("edges: a batch's limits, each at its edge, and the encoder's own size", () => {
  // names: 255 bytes written and read, 256 refused; a writer alike
  const n255 = "s".repeat(255);
  assert.equal(decodeBatch(encodeBatch(n255, n255, 1n, 0n, [ev("x")])).stream, n255);
  assert.throws(() => encodeBatch("s".repeat(256), "w", 1n, 0n, [ev("x")]), InvalidArgumentError);
  assert.throws(() => encodeBatch("s", "w".repeat(256), 1n, 0n, [ev("x")]), InvalidArgumentError);
  assert.throws(() => encodeBatch("s", "", 1n, 0n, [ev("x")]), InvalidArgumentError);
  // keys: 1024 bytes taken, 1025 refused
  assert.equal(decodeBatch(encodeBatch("s", "w", 1n, 0n, [ev("x", new Uint8Array(1024))])).events[0].key.length, 1024);
  assert.throws(() => encodeBatch("s", "w", 1n, 0n, [ev("x", new Uint8Array(1025))]), /key/);
  // events: 65536 taken, 65537 refused
  const many = Array.from({ length: 65536 }, () => ev(""));
  assert.equal(decodeBatch(encodeBatch("s", "w", 1n, 0n, many)).count, 65536);
  assert.throws(() => encodeBatch("s", "w", 1n, 0n, [...many, ev("")]), /65537 events/);
  // sequences: the last one 2^64 - 1, and no further
  assert.equal(decodeBatch(encodeBatch("s", "w", 1n, 0xfffffffffffffffen, [ev("x")])).firstSeq, 0xfffffffffffffffen);
  assert.throws(() => encodeBatch("s", "w", 1n, 0xffffffffffffffffn, [ev("x")]), /overflow/);
  // the batch's bytes: exactly what was sized (8 MiB whole taken, a byte over refused)
  for (const codec of [Codec.None, Codec.Lz4, Codec.Zstd]) {
    const b = encodeBatch("s", "w", 1n, 0n, [ev("ab", "k"), ev("")], codec);
    assert.equal(b.buffer.byteLength >= b.length, true);
    assert.equal(decodeBatch(b).events.length, 2);
  }
  const head = 4 + 2 + 1 + 2 + 1 + 8 + 8 + 4 + 8 + 14 + 4;
  const exact = encodeBatch("s", "w", 1n, 0n, [ev(new Uint8Array((8 << 20) - head))]);
  assert.equal(exact.length, 8 << 20);
  assert.equal(decodeBatch(exact).events[0].payload.length, (8 << 20) - head);
  assert.throws(() => encodeBatch("s", "w", 1n, 0n, [ev(new Uint8Array((8 << 20) - head + 1))]), /too large/);
  assert.throws(() => decodeBatch(new Uint8Array((8 << 20) + 1)), ProtocolError);
  // payloads summing past 32 MiB refused before any is compressed
  assert.throws(() => encodeBatch("s", "w", 1n, 0n, [ev(new Uint8Array(16 << 20)), ev(new Uint8Array((16 << 20) + 1))], Codec.Zstd), /too large/);
});

test("edges: a decoded event owns its bytes, apart from the batch it was read from", () => {
  for (const codec of [Codec.None, Codec.Lz4]) {
    const b = encodeBatch("s", "w", 1n, 0n, [ev("pay", "key")], codec);
    const e = decodeBatch(b).events[0];
    b.fill(0);
    assert.deepEqual([new TextDecoder().decode(e.key), new TextDecoder().decode(e.payload)], ["key", "pay"]);
  }
});

test("edges: a batch header's every check, the checksum written again over the damage", () => {
  const base = encodeBatch("st", "wr", 7n, 3n, [ev("a"), ev("b")]);
  const v = new DataView(base.buffer);
  const set = (f: (d: DataView, b: Uint8Array) => void): Uint8Array => {
    const b = base.slice();
    f(new DataView(b.buffer), b);
    return recrc(b);
  };
  const countAt = 4 + 2 + 2 + 2 + 2 + 8 + 8;
  for (const [what, b] of [
    ["no stream", set((d) => d.setUint16(4, 0, true))],
    ["no writer", set((d) => d.setUint16(8, 0, true))],
    ["count 0", set((d) => d.setUint32(countAt, 0, true))],
    ["count 65537", set((d) => d.setUint32(countAt, 65537, true))],
    ["sequences past 2^64", set((d) => d.setBigUint64(countAt - 8, 0xffffffffffffffffn, true))],
    ["32 bytes, a checksum right", recrc(new Uint8Array(32).fill(0x50))],
  ] as const) {
    assert.throws(() => decodeBatch(b), ProtocolError, what);
  }
  assert.equal(v.getUint32(countAt, true), 2);
  // a name of 255 bytes and one claimed at 256 (its bytes there, the checksum right)
  const long = encodeBatch("s".repeat(255), "w", 1n, 0n, [ev("x")]);
  const grown = new Uint8Array(long.length + 1);
  grown.set(long.subarray(0, 4));
  new DataView(grown.buffer).setUint16(4, 256, true);
  grown.set(long.subarray(6, 6 + 255), 6);
  grown[6 + 255] = 0x73;
  grown.set(long.subarray(6 + 255), 6 + 256);
  assert.throws(() => decodeBatch(recrc(grown)), ProtocolError);
  // a dropped event's flag at its edge: 2^31 dropped, 2^31 - 1 a length
  const z = encodeBatch("s", "w", 1n, 0n, [ev("abc")], Codec.Lz4);
  const at = 4 + 2 + 1 + 2 + 1 + 8 + 8 + 4 + 8 + 4 + 8 + 2;
  assert.equal(new DataView(z.buffer).getUint32(at, true), 3);
  const flagged = z.slice();
  new DataView(flagged.buffer).setUint32(at, 0x80000003, true);
  assert.deepEqual(decodeBatch(recrc(flagged)).events, []);
});

test("edges: a read's batches move the cursor only forward, and an answer of nothing moves nothing", () => {
  const b = encodeBatch("s", "w", 1n, 5n, [ev("x")]);
  const body = new Uint8Array(4 + b.length);
  new DataView(body.buffer).setUint32(0, b.length, true);
  body.set(b, 4);
  // (a batch behind the cursor: its end does not move it back)
  const got = takeBatches(body, false, new Cursor().set("w", 1n, 9n));
  assert.deepEqual([got.events.length, got.batches, got.cursor.get("w", 1n)], [0, 1, 9n]);
  // at its end exactly: nothing new, the cursor where it was
  assert.equal(takeBatches(body, false, new Cursor().set("w", 1n, 6n)).cursor.get("w", 1n), 6n);
  assert.deepEqual(takeBatches(new Uint8Array(), false, new Cursor()).batches, 0);
  assert.throws(() => takeBatches(Uint8Array.of(0, 0, 0), false, new Cursor()), ProtocolError);
  assert.throws(() => takeBatches(Uint8Array.of(1, 0, 0, 0), false, new Cursor()), ProtocolError);
  // timed: n times, each a u64, then n batches
  const timed = new Uint8Array(4 + 8 + body.length);
  new DataView(timed.buffer).setUint32(0, 1, true);
  timed.set(body, 12);
  assert.equal(takeBatches(timed, true, new Cursor()).events.length, 1);
  assert.equal(takeBatches(Uint8Array.of(0, 0, 0, 0), true, new Cursor()).batches, 0);
  assert.throws(() => takeBatches(timed.subarray(0, 11), true, new Cursor()), ProtocolError);
  const two = new Uint8Array(4 + 16 + body.length);
  new DataView(two.buffer).setUint32(0, 2, true);
  two.set(body, 20);
  assert.throws(() => takeBatches(two, true, new Cursor()), ProtocolError);
});

test("edges: frames, acks and owner frames at their limits", () => {
  const h = (n: number) => {
    const b = new Uint8Array(13);
    new DataView(b.buffer).setUint32(0, n, true);
    return b;
  };
  assert.equal(frameHeader(h(9)).bodyLen, 0);
  assert.equal(frameHeader(h(16 << 20)).bodyLen, (16 << 20) - 9);
  assert.throws(() => frameHeader(h(8)), ProtocolError);
  assert.throws(() => frameHeader(h((16 << 20) + 1)), ProtocolError);
  assert.deepEqual(frameHeader(encodeFrame(K.Owner, 2 ** 40, new Uint8Array(3))), { kind: K.Owner, id: 2 ** 40, bodyLen: 3 });
  const many = encodeAppendMany([Uint8Array.of(1, 2), Uint8Array.of(3)]);
  assert.deepEqual([...many], [2, 0, 0, 0, 1, 2, 1, 0, 0, 0, 3]);
  assert.deepEqual(decodeOwner(Uint8Array.of(0, 0, 0, 0)), { head: new Uint8Array(), tail: new Uint8Array() });
  assert.deepEqual([...decodeOwner(Uint8Array.of(1, 0, 0, 0, 7, 8)).tail], [8]);
  assert.throws(() => decodeOwner(Uint8Array.of(0, 0, 0)), ProtocolError);
  assert.throws(() => decodeOwner(Uint8Array.of(2, 0, 0, 0, 7)), ProtocolError);
});

test("edges: answers' shapes refused unless whole", () => {
  for (const bad of ["1", "[[\"w\",1]]", "[[\"w\",1,2,3]]", "[[1,1,2]]", "[[\"w\",-1,2]]", "[[\"w\",1,1.5]]", "[\"w\"]"]) {
    assert.throws(() => cursorFromJson(parseJson(bad)), ProtocolError, bad);
  }
  assert.equal(cursorFromJson(parseJson('[["w",18446744073709551615,0]]')).get("w", 0xffffffffffffffffn), 0n);
  for (const bad of ["1", "[256]", "[-1]", "[1.5]", '["a"]']) assert.throws(() => jsonBytes(parseJson(bad)), ProtocolError, bad);
  assert.deepEqual([...jsonBytes(parseJson("[0,255]"))], [0, 255]);
  // ends: an answer of another op, or a part of it that is not whole, refused (R18)
  const ends = (n: string, e = "[]") => parseJson(`{"op":"ends","ends":${e},"newest":${n}}`);
  assert.equal(endsNewest(ends('[["w",7],["x",9],["w",5]]'), "w"), 7n);
  assert.equal(endsNewest(ends("[]", '[["w",1,0,2]]'), "w"), 0n);
  assert.equal(endsNewest(ends('[["w",18446744073709551615]]'), "w"), 0xffffffffffffffffn);
  for (const bad of [
    '{"op":"nodes","ends":[],"newest":[]}',
    '{"op":"ends","newest":[]}',
    '{"op":"ends","ends":[]}',
    '{"op":"ends","ends":{},"newest":[]}',
    '{"op":"ends","ends":[],"newest":{}}',
    '{"op":"ends","ends":[],"newest":[["w"]]}',
    '{"op":"ends","ends":[],"newest":[["w",1,2]]}',
    '{"op":"ends","ends":[],"newest":[[1,1]]}',
    '{"op":"ends","ends":[],"newest":[["w",-1]]}',
    '{"op":"ends","ends":[],"newest":[["w",1.5]]}',
    '{"op":"ends","ends":[],"newest":["w"]}',
    '{"op":"ends","ends":[1],"newest":[]}',
    '{"op":"ends","ends":[["w",1,0]],"newest":[]}',
    '{"op":"ends","ends":[[1,1,0,2]],"newest":[]}',
    '{"op":"ends","ends":[["w",1,0,-2]],"newest":[]}',
    '{"op":"ends","ends":[["w",1,"0",2]],"newest":[]}',
    '{"op":"ends","ends":[["w","1",0,2]],"newest":[]}',
    "[]",
  ]) {
    assert.throws(() => endsNewest(parseJson(bad), "w"), ProtocolError, bad);
  }
  // latest: each malformed part refused
  const ok = (e: string, o = "[[1,\"w\",1,1]]", f = "0") => parseJson(`{"op":"latest","entries":${e},"order":${o},"floor":${f}}`);
  assert.throws(() => mergeLatest([parseJson('{"op":"latest"}')]), ProtocolError);
  assert.throws(() => mergeLatest([ok("[[[1]]]")]), ProtocolError);
  assert.throws(() => mergeLatest([ok("[1]")]), ProtocolError);
  assert.throws(() => mergeLatest([ok("[[[1],[2]]]", "[[1,2,1,1]]")]), ProtocolError);
  assert.throws(() => mergeLatest([ok("[[[1],[2]]]", "[[1,\"w\",1]]")]), ProtocolError);
  assert.throws(() => mergeLatest([ok("[[[1],[2]]]", "[[1,\"w\",-1,1]]")]), ProtocolError);
  assert.throws(() => mergeLatest([ok("[[[1],[2]]]", "[[\"t\",\"w\",1,1]]")]), ProtocolError);
  assert.throws(() => mergeLatest([ok("[[[1],[2]]]", "[[1,\"w\",1,\"s\"]]")]), ProtocolError);
  assert.throws(() => mergeLatest([ok("[[[1],[2]]]", undefined, "-1")]), ProtocolError);
  assert.deepEqual(mergeLatest([ok("[[[1],[2]]]", undefined, "null")]).length, 1);
  // a value at the floor's epoch kept, one below dropped
  assert.equal(mergeLatest([ok("[[[1],[2]]]", "[[1,\"w\",3,1]]", "3")]).length, 1);
  assert.equal(mergeLatest([ok("[[[1],[2]]]", "[[1,\"w\",2,1]]", "3")]).length, 0);
  // each part of the order decides alone: time, writer (by bytes), epoch, seq; then the smaller value
  const two = (a: string, b: string, va = "[1]", vb = "[2]") =>
    mergeLatest([ok(`[[[7],${va}]]`, `[${a}]`), ok(`[[[7],${vb}]]`, `[${b}]`)]).map((e) => [...e.value]);
  assert.deepEqual(two('[2,"a",1,1]', '[1,"b",9,9]'), [[1]]);
  assert.deepEqual(two('[1,"a",1,1]', '[2,"a",1,1]'), [[2]]);
  assert.deepEqual(two('[1,"b",1,1]', '[1,"a",9,9]'), [[1]]);
  assert.deepEqual(two('[1,"￿",1,1]', '[1,"🌍",1,1]'), [[2]]); // (U+1F30D's UTF-8 sorts after U+FFFF's)
  assert.deepEqual(two('[1,"a",2,1]', '[1,"a",1,9]'), [[1]]);
  assert.deepEqual(two('[1,"a",1,1]', '[1,"a",2,1]'), [[2]]);
  assert.deepEqual(two('[1,"a",1,2]', '[1,"a",1,1]'), [[1]]);
  assert.deepEqual(two('[1,"a",1,1]', '[1,"a",1,2]'), [[2]]);
  assert.deepEqual(two('[1,"a",1,1]', '[1,"a",1,1]', "[5]", "[3]"), [[3]]);
  assert.deepEqual(two('[1,"a",1,1]', '[1,"a",1,1]', "[3]", "[5]"), [[3]]);
  // keys sorted by bytes, a prefix first
  const keys = mergeLatest([parseJson('{"op":"latest","entries":[[[2],[0]],[[1,0],[0]],[[1],[0]]],"order":[[1,"w",1,1],[1,"w",1,1],[1,"w",1,1]],"floor":0}')]);
  assert.deepEqual(keys.map((e) => [...e.key]), [[1], [1, 0], [2]]);
  // an answer without its values' order is refused, not taken alone; another's floor counts
  const unordered = parseJson('{"op":"latest","entries":[[[1],[1]]]}');
  const floored = parseJson('{"op":"latest","entries":[],"order":[],"floor":9}');
  assert.throws(() => mergeLatest([unordered, floored]), ProtocolError);
  assert.throws(() => mergeLatest([parseJson('{"op":"latest","entries":[[[1],[1]]],"order":[]}')]), ProtocolError);
  assert.equal(mergeLatest([ok("[[[1],[2]]]", "[[1,\"w\",8,1]]"), floored]).length, 0);
});

test("edges: LZ4 blocks broken at each of the reader's checks", () => {
  const good = lz4Encode(new TextEncoder().encode("abcabcabcabcabcabcabcabcabc".repeat(3)));
  assert.equal(lz4Decode(good, 81)?.length, 81);
  const cases: [string, number[], number][] = [
    ["empty, a length wanted", [], 1],
    ["a token alone", [0x10], 1],
    ["15 literals, their length byte missing", [0xf0], 20],
    ["a literal length past the output", [0xf0, 0xff, 0xff], 20],
    ["literals past the block", [0x30, 1, 2], 3],
    ["literals past the output", [0x30, 1, 2, 3], 2],
    ["a match without its offset", [0x10, 1, 0], 6],
    ["a match of offset 0", [0x10, 1, 0, 0], 6],
    ["a match before the start", [0x10, 1, 2, 0], 6],
    ["15 match bytes, their length missing", [0x1f, 1, 1, 0], 30],
    ["a match length past the output", [0x1f, 1, 1, 0, 0xff], 30],
    ["a match past the output", [0x10, 1, 1, 0], 4],
    ["the output not filled", [0x20, 1, 2], 3],
  ];
  for (const [what, b, n] of cases) assert.equal(lz4Decode(Uint8Array.from(b), n), null, what);
  assert.deepEqual([...lz4Decode(new Uint8Array(), 0)!], []);
  // a match of 15 + 255 + 1 bytes after one literal, and literals of 15 + 255 + 2
  assert.deepEqual([...lz4Decode(Uint8Array.from([0x1f, 9, 1, 0, 255, 1, 0x00]), 1 + 4 + 15 + 255 + 1)!], new Array(276).fill(9));
  const lits = [0xf0, 255, 2, ...new Array(272).fill(4)];
  assert.equal(lz4Decode(Uint8Array.from(lits), 272)?.length, 272);
  // the encoder: every run length across 255's edges, and a match at the farthest offset
  fc.assert(
    fc.property(fc.integer({ min: 0, max: 600 }), fc.integer({ min: 0, max: 600 }), (a, b) => {
      const d = new Uint8Array(a + b + 20);
      d.set(new Uint8Array(a).map((_, i) => (i * 37 + 11) & 0xff));
      d.fill(5, a, a + b);
      assert.deepEqual(lz4Decode(lz4Encode(d), d.length), d);
    }),
    { numRuns: 100 },
  );
  const far = new Uint8Array(65536 + 64).map((_, i) => (i * 2654435761) >>> 24);
  far.set(far.subarray(0, 32), 65535);
  assert.deepEqual(lz4Decode(lz4Encode(far), far.length), far);
  // compressible input compresses, and the last 5 bytes stay literals
  const rep = new Uint8Array(4000).fill(1);
  const enc = lz4Encode(rep);
  assert.ok(enc.length < 100, `${enc.length}`);
  assert.deepEqual([...enc.subarray(enc.length - 5)], [1, 1, 1, 1, 1]);
});

test("edges: zstd frames, each part of the header and the blocks checked", () => {
  const raw = new TextEncoder().encode("leader0 ".repeat(40));
  const z = zstdEncode(raw);
  assert.ok(z.length < raw.length);
  assert.deepEqual(zstdDecode(z, raw.length), raw);
  // a frame with its checksum, a dictionary id, a window descriptor: one frame of its length
  const zs = zlib as unknown as { zstdCompressSync(b: Uint8Array, o?: object): Uint8Array; constants: Record<string, number> };
  const withSum = zs.zstdCompressSync(raw, { pledgedSrcSize: raw.length, params: { [zs.constants.ZSTD_c_checksumFlag]: 1 } });
  assert.equal((withSum[4] >> 2) & 1, 1);
  assert.deepEqual(zstdDecode(withSum, raw.length), raw);
  assert.equal(zstdDecode(withSum.subarray(0, withSum.length - 1), raw.length), null);
  const fcs2 = zs.zstdCompressSync(new Uint8Array(300), { pledgedSrcSize: 300 });
  assert.ok(oneZstdFrame(fcs2, 300));
  assert.ok(!oneZstdFrame(fcs2, 301));
  // a header broken each way
  const frame = (fhd: number, rest: number[]) => Uint8Array.from([0x28, 0xb5, 0x2f, 0xfd, fhd, ...rest]);
  const rawBlock = [0x19, 0, 0, 1, 2, 3]; // (last, raw, 3 bytes)
  assert.ok(oneZstdFrame(frame(0x20, [3, ...rawBlock]), 3));
  assert.deepEqual(zstdDecode(frame(0x20, [3, ...rawBlock]), 3), Uint8Array.of(1, 2, 3));
  assert.ok(!oneZstdFrame(frame(0x28, [3, ...rawBlock]), 3), "a reserved bit");
  assert.ok(!oneZstdFrame(frame(0x00, [0x50, ...rawBlock]), 3), "no length said");
  assert.ok(oneZstdFrame(frame(0x21, [9, 3, ...rawBlock]), 3), "a dictionary id of a byte");
  // a 2-byte length counts from 256: 3 there is 259 (an RLE block of 259 bytes)
  const fcs2b = frame(0x40, [0x50, 3, 0, 0x1b, 0x08, 0x00, 7]);
  assert.ok(oneZstdFrame(fcs2b, 259));
  assert.ok(!oneZstdFrame(fcs2b, 3));
  assert.equal(zstdDecode(fcs2b, 259)?.length, 259);
  // a 4- and an 8-byte length
  assert.ok(oneZstdFrame(frame(0xa0, [3, 0, 0, 0, ...rawBlock]), 3));
  assert.ok(oneZstdFrame(frame(0xe0, [3, 0, 0, 0, 0, 0, 0, 0, ...rawBlock]), 3));
  assert.ok(!oneZstdFrame(frame(0xe0, [3, 0, 0, 0, 0, 0, 0, 1, ...rawBlock]), 3));
  // a window descriptor (not single-segment) before a 4-byte length
  assert.ok(oneZstdFrame(frame(0x80, [0x50, 3, 0, 0, 0, ...rawBlock]), 3));
  assert.deepEqual(zstdDecode(frame(0x80, [0x50, 3, 0, 0, 0, ...rawBlock]), 3), Uint8Array.of(1, 2, 3));
  assert.ok(!oneZstdFrame(frame(0x20, [3]), 3), "no block");
  assert.ok(!oneZstdFrame(frame(0x20, [3, 0x1f, 0, 0]), 3), "a reserved block type");
  assert.ok(!oneZstdFrame(frame(0x20, [3, 0x18, 0, 0, 1, 2, 3]), 3), "no last block");
  assert.ok(oneZstdFrame(frame(0x20, [3, 0x1b, 0, 0, 7]), 3), "an RLE block: one byte");
  assert.deepEqual(zstdDecode(frame(0x20, [3, 0x1b, 0, 0, 7]), 3), Uint8Array.of(7, 7, 7));
  assert.ok(!oneZstdFrame(frame(0x20, [3, 0x1b, 0, 0, 7, 0]), 3), "a byte after");
  assert.ok(!oneZstdFrame(frame(0x60, [3, 0, 0, 0, 0]).subarray(0, 8), 3), "its length cut");
  assert.ok(!oneZstdFrame(Uint8Array.of(0x28, 0xb5, 0x2f, 0xfd), 0), "no header");
  assert.ok(!oneZstdFrame(Uint8Array.of(0x27, 0xb5, 0x2f, 0xfd, 0x20, 0, 1, 0, 0), 0), "a legacy magic");
  assert.equal(zstdDecode(frame(0x20, [3, 0x1d, 0, 0, 1, 2, 3]), 3), null, "a compressed block of garbage");
});

test("edges: JSON's every rule, at its edge", () => {
  assert.deepEqual(parseJson(' \t\r\n{ "a" : [ 1 , 2 ] , "b" : { } , "c" : [ ] } \n'), Object.assign(Object.create(null), { a: [1n, 2n], b: Object.create(null), c: [] }));
  assert.equal(parseJson('"\\b\\f\\n\\r\\t\\/\\\\\\"\\u00e9\\ud83c\\udf0d"'), '\b\f\n\r\t/\\"é🌍');
  assert.equal(parseJson('"a\\u0041b"'), "aAb");
  assert.deepEqual([parseJson("true"), parseJson("false"), parseJson("null")], [true, false, null]);
  assert.deepEqual([parseJson("-0"), parseJson("0"), parseJson("1.5"), parseJson("1e3"), parseJson("-2E-1")], [-0n, 0n, 1.5, 1000, -0.2]);
  assert.equal(parseJson("18446744073709551616"), 18446744073709551616n);
  assert.equal(asU64(18446744073709551616n), undefined);
  assert.equal(asU64(-1n), undefined);
  assert.equal(asU64(1), undefined);
  assert.equal(asU64(0xffffffffffffffffn), 0xffffffffffffffffn);
  // depth: 64 nested taken, 65 refused
  assert.ok(parseJson("[".repeat(64) + "]".repeat(64)));
  assert.throws(() => parseJson("[".repeat(65) + "]".repeat(65)), ProtocolError);
  assert.ok(parseJson('{"a":'.repeat(64) + "1" + "}".repeat(64)));
  assert.throws(() => parseJson('{"a":'.repeat(65) + "1" + "}".repeat(65)), ProtocolError);
  for (const bad of ['{"a":1 "b":2}', "[1 2]", "{1:2}", '{"a" 1}', '"\\u00g0"', '"\\uZZZZ"', "x1", "+1", ".5", "1.", "tru", "nul", "fals", '"\u0001"', "[", '{"a":1', "01"]) {
    assert.throws(() => parseJson(bad), ProtocolError, bad);
  }
  assert.equal(stringify(parseJson('{"a":[1,"x",null,true,1.5]}')), '{"a":[1,"x",null,true,1.5]}');
});

test("edges: addresses, each form and each refusal", () => {
  assert.deepEqual(parseAddr("tcp://127.0.0.1:1"), { text: "tcp://127.0.0.1:1", tls: false, host: "127.0.0.1", port: 1 });
  assert.deepEqual(parseAddr("tls://[::1]:65535"), { text: "tls://[::1]:65535", tls: true, host: "::1", port: 65535 });
  assert.equal(parseAddr("tcp://node-1.example:7000").host, "node-1.example");
  for (const bad of ["tcp://h:0", "tcp://h:65536", "tcp://h:", "udp://h:1", "xtcp://h:1", "tcp://h:1/x", "tcp://:1", "tcp://h:123456", " tcp://h:1", "tcp://a:b:1"]) {
    assert.throws(() => parseAddr(bad), InvalidArgumentError, bad);
  }
});
