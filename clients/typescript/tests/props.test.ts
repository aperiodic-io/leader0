// Property and model tests (fast-check; FC_SEED replays a run, FC_RUNS sets how many): batches
// round-trip and refuse any flipped bit or cut; a read's batches against a reference of what a
// cursor takes; JSON with exact u64s; LZ4 and zstd blocks; the merge of nodes' newest values
// against a reference; xxh3 at a length of each of its branches.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";

import fc from "fast-check";

import { epochNow, nextEpoch } from "../src/clock.ts";
import { fencedAbove } from "../src/owner.ts";
import { RefusedError } from "../src/errors.ts";
import { crc32c } from "../src/crc32c.ts";
import { Cursor, joinPositions } from "../src/cursor.ts";
import {
  ProtocolError,
  dedupKey,
  xxh3_128,
  xxh3_64,
} from "../src/index.ts";
import { type JsonValue, parseJson, stringify } from "../src/json.ts";
import { lz4Decode, lz4Encode } from "../src/lz4.ts";
import {
  Codec,
  type EventIn,
  decodeBatch,
  decodeOwner,
  encodeBatch,
  encodeFrame,
  frameHeader,
  mergeLatest,
  endsNewest,
  ownerRequest,
  splitAcks,
  startAt,
  takeBatches,
} from "../src/wire.ts";
import { oneZstdFrame, zstdDecode, zstdEncode } from "../src/zstd.ts";

const runs = Number(process.env.FC_RUNS ?? 200);
const params = { numRuns: runs, seed: process.env.FC_SEED ? Number(process.env.FC_SEED) : undefined };

const u64 = fc.bigInt({ min: 0n, max: 0xffffffffffffffffn });
const name = fc
  .string({ unit: "grapheme", minLength: 1, maxLength: 40 })
  .filter((s) => {
    const n = new TextEncoder().encode(s).length;
    return n >= 1 && n <= 255;
  });
const bytes = (max: number) => fc.uint8Array({ maxLength: max });
const event = fc.record({ timeUs: u64, key: bytes(64), payload: fc.oneof(bytes(300), fc.constantFrom(new Uint8Array(200).fill(97))) });
const codec = fc.constantFrom(Codec.None, Codec.Lz4, Codec.Zstd);

test("props: an epoch after a refusal is past its own and the newest a node named, and at least the clock (R18)", () => {
  // Why: a producer's epoch after a refusal is above its own and above the newest of its writer
  // a node named, or the node refuses it again; and at least the clock, so a later producer of
  // the writer still fences it (the Rust SDK's next_epoch; the CursorBound model, NewestPlusOne,
  // Fence). It never passes u64's top: an epoch is a u64 on the wire.
  const max = 0xffffffffffffffffn;
  const edge = fc.oneof(u64, fc.constantFrom(0n, 1n, max - 1n, max));
  fc.assert(
    fc.property(edge, edge, edge, (now, old, newest) => {
      const e = nextEpoch(now, old, newest);
      assert.ok(e <= max);
      assert.ok(e >= now);
      assert.ok(e > old || old === max);
      assert.ok(e > newest || newest === max);
      // (and no further than it must go)
      const up = (x: bigint) => (x < max ? x + 1n : max);
      assert.ok(e === now || e === up(old) || e === up(newest), `${e}`);
    }),
    params,
  );
});

test("props: a claim after a refusal is past its fence and the clock; only a fence at or above the claim is retried", () => {
  // Why: a claim after a refusal is above the fence the refusal named and at least the clock
  // (nextEpoch(now, 0, fence); the OwnedClockAhead model, past_fence): below the fence it is
  // refused again, below the clock it is behind a claim this clock already made. A fence below
  // the claim is a newer owner's, and the answer (fencedAbove names none).
  const max = 0xffffffffffffffffn;
  const edge = fc.oneof(u64, fc.constantFrom(0n, 1n, max - 1n, max));
  fc.assert(
    fc.property(edge, edge, edge, (now, fence, claimed) => {
      const e = nextEpoch(now, 0n, fence);
      assert.ok(e >= now);
      assert.ok(e > fence || fence === max);
      assert.ok(e === now || e === (fence < max ? fence + 1n : max) || e === 1n);
      const refused = new RefusedError("w", "fenced", fence);
      assert.equal(fencedAbove(refused, claimed), fence >= claimed ? fence : undefined);
      assert.equal(fencedAbove(new RefusedError("w", "deleted", fence), claimed), undefined);
      assert.equal(fencedAbove(new Error("x"), claimed), undefined);
    }),
    params,
  );
});

test("props: every epoch the process takes is above the one before, and the wall clock's (R18)", async () => {
  // Why: two producers never share a writer and an epoch (a batch of one under the other's
  // identity is a Conflict), and a later one fences an earlier: taken at once, or on a clock
  // that read the same twice, an epoch is still above the one before (Rust's epoch_nanos).
  const all = Array.from({ length: 50_000 }, () => epochNow());
  for (let i = 1; i < all.length; i++) assert.ok(all[i] > all[i - 1], `${all[i]} after ${all[i - 1]}`);
  assert.ok(all[0] > 1_577_836_800_000_000_000n, `${all[0]}`); // (after 2020-01-01)
  // (the clock's, in ns: one taken 200 ms later is about 200 ms on)
  const a = epochNow();
  await new Promise((ok) => setTimeout(ok, 200));
  const gone = epochNow() - a;
  assert.ok(gone >= 150_000_000n && gone < 5_000_000_000n, `${gone} ns`);
});

test("props: an Ends answer names its writer's newest epoch, and any other shape is refused (R18)", () => {
  // Why: a producer refused by a node's fence goes past the newest epoch of its writer the node
  // names; another writer's is not its own, and an answer that does not read names nothing.
  const writer = fc.constantFrom("w", "x", "é");
  fc.assert(
    fc.property(fc.array(fc.tuple(writer, u64), { maxLength: 6 }), writer, (newest, w) => {
      const doc = parseJson(stringify({ op: "ends", ends: [["w", 1n, 0n, 2n]], newest: newest.map(([a, b]) => [a, b]) }));
      const mine = newest.filter(([a]) => a === w).map(([, b]) => b);
      assert.equal(endsNewest(doc, w), mine.reduce((a, b) => (b > a ? b : a), 0n));
    }),
    params,
  );
});

test("props: a batch of any identity, events and codec reads back as written", () => {
  fc.assert(
    fc.property(name, name, u64, fc.bigInt({ min: 0n, max: 1n << 62n }), fc.array(event, { minLength: 1, maxLength: 20 }), codec, (s, w, epoch, first, evs, cd) => {
      const b = decodeBatch(encodeBatch(s, w, epoch, first, evs, cd));
      assert.equal(b.stream, s);
      assert.equal(b.writer, w);
      assert.equal(b.epoch, epoch);
      assert.equal(b.firstSeq, first);
      assert.equal(b.count, evs.length);
      assert.deepEqual(
        b.events.map((e) => [e.seq, e.timeUs, [...e.key], [...e.payload]]),
        evs.map((e, i) => [first + BigInt(i), e.timeUs, [...e.key], [...e.payload]]),
      );
    }),
    params,
  );
});

test("props: any flipped bit, any cut and any byte added refuse a batch", () => {
  fc.assert(
    fc.property(fc.array(event, { minLength: 1, maxLength: 5 }), codec, fc.nat(), fc.nat(7), (evs, cd, at, bit) => {
      const b = encodeBatch("s", "w", 1n, 0n, evs, cd);
      const v = b.slice();
      v[at % b.length] ^= 1 << bit;
      assert.throws(() => decodeBatch(v), ProtocolError);
      assert.throws(() => decodeBatch(b.subarray(0, at % b.length)), ProtocolError);
      const longer = new Uint8Array(b.length + 1);
      longer.set(b);
      assert.throws(() => decodeBatch(longer), ProtocolError);
    }),
    params,
  );
});

test("model: a read's batches take what a reference cursor says, and move it past each batch", () => {
  // logs (writer, epoch), each batch of one: seq ranges; a cursor's start per log
  const batch = fc.record({ w: fc.constantFrom("a", "b"), e: fc.constantFrom(1n, 2n), first: fc.bigInt({ min: 0n, max: 20n }), n: fc.integer({ min: 1, max: 4 }) });
  const start = fc.array(fc.record({ w: fc.constantFrom("a", "b"), e: fc.constantFrom(1n, 2n), seq: fc.bigInt({ min: 0n, max: 25n }) }), { maxLength: 4 });
  fc.assert(
    fc.property(fc.array(batch, { maxLength: 6 }), start, fc.boolean(), (bs, st, timed) => {
      const cur = new Cursor();
      for (const x of st) cur.set(x.w, x.e, x.seq);
      const encoded = bs.map((b) =>
        encodeBatch("s", b.w, b.e, b.first, Array.from({ length: b.n }, (_, i) => ({ timeUs: BigInt(i), payload: `${b.w}${b.e}:${b.first + BigInt(i)}` }))),
      );
      const parts: number[] = [];
      if (timed) {
        const head = new Uint8Array(4 + 8 * bs.length);
        new DataView(head.buffer).setUint32(0, bs.length, true);
        parts.push(...head);
      }
      for (const e of encoded) {
        const l = new Uint8Array(4);
        new DataView(l.buffer).setUint32(0, e.length, true);
        parts.push(...l, ...e);
      }
      const got = takeBatches(Uint8Array.from(parts), timed, cur);
      // the reference: a map of positions, moved batch by batch
      const pos = new Map<string, bigint>(st.map((x) => [`${x.w}/${x.e}`, x.seq]));
      for (const x of st) pos.set(`${x.w}/${x.e}`, x.seq);
      const want: string[] = [];
      for (const b of bs) {
        const k = `${b.w}/${b.e}`;
        const from = pos.get(k) ?? 0n;
        for (let i = 0n; i < BigInt(b.n); i++) if (b.first + i >= from) want.push(`${b.w}${b.e}:${b.first + i}`);
        const end = b.first + BigInt(b.n);
        if (!pos.has(k) || end > pos.get(k)!) pos.set(k, end);
      }
      assert.deepEqual(got.events.map((e) => new TextDecoder().decode(e.payload)), want);
      assert.equal(got.batches, bs.length);
      for (const [k, v] of pos) {
        const [w, e] = k.split("/");
        assert.equal(got.cursor.get(w, BigInt(e)), v);
      }
      // the cursor given is not moved: a damaged answer moves nothing
      assert.equal(cur.size, new Set(st.map((x) => `${x.w}/${x.e}`)).size);
    }),
    params,
  );
});

test("props: JSON of any shape reads back, whole numbers exact as u64", () => {
  const value: fc.Arbitrary<JsonValue> = fc.letrec<{ v: JsonValue }>((tie) => ({
    v: fc.oneof(
      { depthSize: "small" },
      fc.constant(null),
      fc.boolean(),
      u64,
      fc.string(),
      fc.double({ noNaN: true, noDefaultInfinity: true }).filter((d) => !Number.isInteger(d)),
      fc.array(tie("v"), { maxLength: 4 }),
      fc.dictionary(fc.string(), tie("v"), { maxKeys: 4 }),
    ),
  })).v;
  fc.assert(
    fc.property(value, (v) => {
      const text = stringify(v);
      assert.deepEqual(parseJson(text), parseJson(stringify(parseJson(text))));
      assert.equal(stringify(parseJson(text)), text);
    }),
    params,
  );
  fc.assert(
    fc.property(fc.jsonValue(), (v) => {
      parseJson(JSON.stringify(v) ?? "null");
    }),
    params,
  );
  fc.assert(
    fc.property(fc.string(), (s) => {
      assert.equal(parseJson(JSON.stringify(s)), s);
    }),
    params,
  );
  for (const bad of ["", "{", "[1,]", '{"a"}', "01", '"\\x"', '"\\u12"', "nul", "1 2", '"a\nb"', "[".repeat(80) + "]".repeat(80), '{"a":1,}']) {
    assert.throws(() => parseJson(bad), ProtocolError, bad);
  }
  assert.throws(() => parseJson(Uint8Array.of(0xff)), ProtocolError);
});

test("props: an LZ4 block of any bytes reads back, and any bytes read as one or are refused", () => {
  const data = fc.oneof(bytes(2000), fc.array(fc.constantFrom(0, 1, 2, 97), { maxLength: 3000 }).map((a) => Uint8Array.from(a)));
  fc.assert(
    fc.property(data, (d) => {
      assert.deepEqual(lz4Decode(lz4Encode(d), d.length), d);
      if (d.length) assert.equal(lz4Decode(lz4Encode(d), d.length - 1), null);
    }),
    params,
  );
  fc.assert(
    fc.property(bytes(64), fc.nat(200), (d, n) => {
      const out = lz4Decode(d, n);
      assert.ok(out === null || out.length === n);
    }),
    params,
  );
  // runs longer than 15 and 270: the length bytes that follow a token
  const long = new Uint8Array(5000).fill(7);
  long.set(new Uint8Array(300).map((_, i) => i), 0);
  assert.deepEqual(lz4Decode(lz4Encode(long), long.length), long);
});

test("props: a zstd block reads back, and only as one frame of its length", () => {
  fc.assert(
    fc.property(bytes(2000), (d) => {
      const z = zstdEncode(d);
      assert.ok(oneZstdFrame(z, d.length));
      assert.deepEqual(zstdDecode(z, d.length), d);
      assert.equal(zstdDecode(z, d.length + 1), null);
      const two = new Uint8Array(2 * z.length);
      two.set(z);
      two.set(z, z.length);
      assert.equal(zstdDecode(two, d.length), null);
    }),
    params,
  );
});

test("model: nodes' newest values merged as a reference merges them", () => {
  const key = fc.constantFrom("k1", "k2", "k3");
  const entry = fc.record({ k: key, v: bytes(3), time: fc.bigInt({ min: 0n, max: 3n }), w: fc.constantFrom("a", "b"), epoch: fc.bigInt({ min: 0n, max: 4n }), seq: fc.bigInt({ min: 0n, max: 3n }) });
  const answer = fc.record({ es: fc.array(entry, { maxLength: 4 }), floor: fc.bigInt({ min: 0n, max: 3n }) });
  fc.assert(
    fc.property(fc.array(answer, { minLength: 1, maxLength: 3 }), (as) => {
      const docs = as.map((a) =>
        parseJson(
          stringify({
            op: "latest",
            entries: a.es.map((e) => [[...new TextEncoder().encode(e.k)].map(BigInt), [...e.v].map(BigInt)]),
            order: a.es.map((e) => [e.time, e.w, e.epoch, e.seq]),
            floor: a.floor,
          }),
        ),
      );
      const floor = as.reduce((m, a) => (a.floor > m ? a.floor : m), 0n);
      const best = new Map<string, (typeof as)[0]["es"][0]>();
      const ord = (e: (typeof as)[0]["es"][0]) => [e.time, e.w, e.epoch, e.seq] as const;
      const cmp = (x: readonly unknown[], y: readonly unknown[]): number => {
        for (let i = 0; i < x.length; i++) if (x[i] !== y[i]) return (x[i] as never) < (y[i] as never) ? -1 : 1;
        return 0;
      };
      const lex = (x: Uint8Array, y: Uint8Array) => cmp([...x, -1], [...y, -1]);
      for (const a of as) {
        for (const e of a.es) {
          if (e.epoch < floor) continue;
          const h = best.get(e.k);
          const c = h ? cmp(ord(h), ord(e)) : -1;
          if (!h || c < 0 || (c === 0 && lex(e.v, h.v) < 0)) best.set(e.k, e);
        }
      }
      const want = [...best.entries()].sort(([a], [b]) => (a < b ? -1 : 1)).map(([k, e]) => [k, [...e.v]]);
      assert.deepEqual(
        mergeLatest(docs).map((e) => [new TextDecoder().decode(e.key), [...e.value]]),
        want,
      );
    }),
    params,
  );
  // an answer without its order (a node before it) is taken alone
  const old = parseJson('{"op":"latest","entries":[[[107],[1]]]}');
  const now = parseJson('{"op":"latest","entries":[[[107],[2]],[[108],[3]]],"order":[[1,"w",1,1],[1,"w",1,2]],"floor":0}');
  assert.deepEqual(mergeLatest([old, now]).map((e) => [...e.value]), [[1]]);
});

// Why (SkipsNone and StartsAtTime of crates/models/src/start_time.rs, at the code): whatever two of
// three nodes hold of a log, and whenever they logged it, a start skips no event on two nodes
// (acknowledged) that may have been sent since (no node logged it, or a later one of its writer's,
// before that time) and that retention did not take on one of the two, and reads none older that two
// logged before it, if both nodes asked took theirs in order and hold the last. And (rule held) a gap
// that every node names, which retention made and nothing fills, is not where a reader starts.
test("props: a start at a time skips nothing logged since and reads nothing older", () => {
  const [lacks, before, after, gone] = [0, 1, 2, 3];
  const c = (seq?: number) => (seq === undefined ? new Cursor() : new Cursor().set("w", 1n, seq));
  const answer = (node: number[]) => {
    const past = Math.max(...[before, after, gone].map((v) => node.lastIndexOf(v))) + 1;
    if (past === 0) return { at: c(), gaps: c(), taken: c() };
    const since = node.indexOf(after);
    const at = since < 0 ? past : since;
    const gap = node.slice(0, at).indexOf(lacks);
    const named = gap >= 0 && node[at - 1] === lacks ? gap : undefined;
    const to = named ?? at;
    return { at: c(at), gaps: c(named), taken: c(node[to - 1] === gone ? to : undefined) };
  };
  const of = (x: Cursor) => Number(x.get("w", 1n) ?? 0n);
  const logged = fc.array(fc.constantFrom(lacks, before, after), { minLength: 5, maxLength: 5 });
  // (retention took what it held of its first few)
  const node = fc.tuple(logged, fc.nat(5)).map(([l, n]) => l.map((v, i) => (i < n && v !== lacks ? gone : v)));
  fc.assert(
    fc.property(node, node, node, (x, y, z) => {
      const start = of(startAt([answer(x), answer(y)]));
      assert.equal(start, of(startAt([answer(y), answer(x)])));
      const inOrder = [x, y].every((n) => {
        const had = n.filter((v) => v === before || v === gone).length;
        const first = n.slice(0, had);
        return first.every((v) => v === before || v === gone) && (had === 0 || first[had - 1] === before);
      });
      for (let i = 0; i < 5; i++) {
        const on = [x[i], y[i], z[i]];
        const old = on.filter((v) => v === before).length;
        const acked = on.filter((v) => v !== lacks).length >= 2;
        const taken = on.slice(0, 2).includes(gone) && on.slice(0, 2).every((v) => v === gone || v === lacks);
        if (i < start) assert.ok(!acked || taken || [x, y, z].some((n) => n.lastIndexOf(before) >= i), `${i} skipped, from ${start}`);
        else assert.ok(!inOrder || old < 2, `${i} is older, from ${start}`);
      }
    }),
    params,
  );
  assert.equal(of(startAt([{ at: c(50), gaps: c(0), taken: c() }, { at: c(60), gaps: c(0), taken: c() }])), 50);
  assert.equal(of(startAt([{ at: c(50), gaps: c(0), taken: c() }, { at: c(55), gaps: c(), taken: c() }])), 55);
});

test("props: frames round-trip their header; acks split back, one an append", () => {
  fc.assert(
    fc.property(fc.integer({ min: 0, max: 255 }), fc.integer({ min: 0, max: Number.MAX_SAFE_INTEGER }), bytes(100), (kind, id, body) => {
      const f = encodeFrame(kind, id, body);
      assert.deepEqual(frameHeader(f), { kind, id, bodyLen: body.length });
    }),
    params,
  );
  fc.assert(
    fc.property(fc.array(fc.tuple(fc.nat(4), fc.uniqueArray(fc.nat(0xffffffff), { maxLength: 9 })), { maxLength: 9 }), fc.integer({ min: 1, max: 7 }), (acks, more) => {
      const each = acks.map(([status, ids]) => {
        const b = new Uint8Array(8 + 4 * ids.length);
        b[0] = 0x80 | status;
        const v = new DataView(b.buffer);
        v.setUint16(6, ids.length, true);
        ids.sort((x, y) => x - y).forEach((id, i) => v.setUint32(8 + 4 * i, id, true));
        return b;
      });
      const all = new Uint8Array(Buffer.concat(each));
      assert.deepEqual(splitAcks(all, each.length).map((a) => [...a]), each.map((a) => [...a]));
      assert.throws(() => splitAcks(new Uint8Array(Buffer.concat([all, new Uint8Array(more)])), each.length + 1), ProtocolError);
    }),
    params,
  );
  fc.assert(
    fc.property(fc.string(), bytes(50), (head, tail) => {
      const d = decodeOwner(ownerRequest(head, tail));
      assert.equal(new TextDecoder().decode(d.head), head);
      assert.deepEqual(d.tail, tail);
    }),
    params,
  );
});

test("model: a cursor keeps one entry a log, its latest sequence, in the order set", () => {
  const op = fc.record({ w: fc.constantFrom("a", "b", "c"), e: fc.bigInt({ min: 0n, max: 2n }), s: u64 });
  fc.assert(
    fc.property(fc.array(op, { maxLength: 20 }), (ops) => {
      const c = new Cursor();
      const m = new Map<string, bigint>();
      for (const o of ops) {
        c.set(o.w, o.e, o.s);
        m.set(`${o.e}\u0000${o.w}`, o.s);
      }
      assert.equal(c.size, m.size);
      for (const [k, s] of m) {
        const [e, w] = k.split("\u0000");
        assert.equal(c.get(w, BigInt(e)), s);
      }
      assert.deepEqual(
        c.entries().map((e) => `${e.epoch}\u0000${e.writer}`),
        [...m.keys()],
      );
      assert.deepEqual(new Cursor(c).entries(), c.clone().entries());
      assert.deepEqual([...c].length, m.size);
    }),
    params,
  );
  assert.throws(() => new Cursor().set("w", -1, 0), RangeError);
  assert.throws(() => new Cursor().set("w", 1.5, 0), RangeError);
  assert.deepEqual(new Cursor().set("w", 1, 2).toJSON(), [["w", "1", "2"]]);
});

test("props: a dedup id travels as itself up to 1024 bytes, a longer one as its xxh3-128", () => {
  fc.assert(
    fc.property(bytes(3000), (id) => {
      const k = dedupKey(id);
      if (id.length <= 1024) assert.deepEqual(k, id);
      else {
        const { lo, hi } = xxh3_128(id);
        const v = new DataView(k.buffer);
        assert.deepEqual([k.length, v.getBigUint64(0, true), v.getBigUint64(8, true)], [16, lo, hi]);
      }
    }),
    params,
  );
});

test("xxh3-64 and -128 at a length of each of their branches, as the reference computes them", () => {
  const vs = JSON.parse(readFileSync(new URL("./xxh3_vectors.json", import.meta.url), "utf8")) as { len: number; h64: string; lo: string; hi: string }[];
  const buf = new Uint8Array(3000).map((_, i) => (i * 31 + Math.floor(i / 7)) & 0xff);
  for (const v of vs) {
    const b = buf.subarray(0, v.len);
    assert.equal(xxh3_64(b), BigInt(v.h64), `64 of ${v.len}`);
    assert.deepEqual(xxh3_128(b), { lo: BigInt(v.lo), hi: BigInt(v.hi) }, `128 of ${v.len}`);
  }
});

test("crc32c: the standard check value, and slicing agrees with bytewise", () => {
  assert.equal(crc32c(new TextEncoder().encode("123456789")), 0xe3069283);
  fc.assert(
    fc.property(bytes(100), fc.nat(100), (b, cut) => {
      const at = Math.min(cut, b.length);
      // (a crc of a range is the crc of those bytes alone)
      assert.equal(crc32c(b, at), crc32c(b.slice(at)));
    }),
    params,
  );
});

test("props: an event that cannot be encoded is refused before anything is sent", () => {
  const ok: EventIn = { timeUs: 1n, payload: "x" };
  assert.throws(() => encodeBatch("s", "w", 1n, 0n, [ok], 9 as Codec), /codec/);
  assert.throws(() => encodeBatch("s", "w", 1n, 0n, Array(65537).fill(ok)), /65537 events/);
  assert.throws(() => encodeBatch("s", "w", -1n, 0n, [ok]), RangeError);
  assert.throws(() => encodeBatch("s", "w", 1n, 0n, [{ timeUs: 1n, payload: new Uint8Array(33 << 20) }], Codec.Zstd), /too large/);
});

// The join of two of a group's positions (`joinPositions`; the Resume model's rule A, `ResumeLogs`'
// `LogFloor`, crates/models/src/consumers.rs; crates/wire/src/cursor.rs `join_positions`), against a
// reference: where a cursor reads a log is its entry, else "for good" below a later epoch's fold mark.
const FOLDED = 2n ** 64n - 1n;
const readsAt = (c: Cursor, w: string, e: bigint): bigint => {
  const named = c.get(w, e);
  if (named !== undefined) return named;
  return c.entries().some((x) => x.writer === w && x.epoch > e && x.seq === FOLDED) ? FOLDED : 0n;
};
const smallCursor = fc
  .array(fc.tuple(fc.constantFrom("a", "b"), fc.integer({ min: 1, max: 4 }), fc.constantFrom(0n, 1n, 5n, FOLDED)), { maxLength: 8 })
  .map((es) => new Cursor(es.map(([writer, epoch, seq]) => ({ writer, epoch: BigInt(epoch), seq }))));
// (every log the cursors could name, and epochs on either side: one neither names must not turn read)
const logs = ["a", "b", "c"].flatMap((w) => [0n, 1n, 2n, 3n, 4n, 5n, FOLDED].map((e) => [w, e] as const));

test("props: a group's positions join to the further each reads per log, in the same form whatever the order", () => {
  fc.assert(
    fc.property(smallCursor, smallCursor, smallCursor, fc.constantFrom(0n, 1n), fc.constantFrom(0n, 1n), (a, b, c, ga, gb) => {
      const ab = joinPositions(ga, a, gb, b);
      const ba = joinPositions(gb, b, ga, a);
      assert.equal(ab.generation, ga > gb ? ga : gb);
      assert.deepEqual(ab.cursor.toJSON().sort(), ba.cursor.toJSON().sort());
      const reads = ga === gb ? (w: string, e: bigint) => { const x = readsAt(a, w, e), y = readsAt(b, w, e); return x > y ? x : y; } : (w: string, e: bigint) => readsAt(ga > gb ? a : b, w, e);
      for (const [w, e] of logs) assert.equal(readsAt(ab.cursor, w, e), reads(w, e), `${w}/${e}`);
      // (idempotent, and associative in what it reads)
      const again = joinPositions(ab.generation, ab.cursor, ab.generation, ab.cursor);
      assert.deepEqual(again.cursor.toJSON().sort(), ab.cursor.toJSON().sort());
      const left = joinPositions(0n, joinPositions(0n, a, 0n, b).cursor, 0n, c).cursor;
      const right = joinPositions(0n, a, 0n, joinPositions(0n, b, 0n, c).cursor).cursor;
      assert.deepEqual(left.toJSON().sort(), right.toJSON().sort());
    }),
    params,
  );
});

test("a position that a fold left out does not come back from an answer that names the log", () => {
  const folded = new Cursor().set("w", 2n, FOLDED);
  const old = new Cursor().set("w", 1n, 5n);
  assert.deepEqual(joinPositions(0n, folded, 0n, old).cursor.toJSON(), [["w", "2", FOLDED.toString()]]);
  // (the higher generation's is its whole, in its normal form: a fold's lower marks are said by the top one)
  const both = new Cursor().set("w", 1n, FOLDED).set("w", 2n, FOLDED);
  assert.deepEqual(joinPositions(1n, both, 0n, old), { generation: 1n, cursor: folded });
});
