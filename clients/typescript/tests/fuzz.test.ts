// A fuzz-style test of every decoder of bytes from a node (batches, a read's answers, frames,
// owners' answers, JSON answers, the newest values' merge), seeded from the golden corpus: each
// input mutated (bits flipped, bytes set, cut, spliced, lengths grown) must read or be refused
// with a ProtocolError, never another exception, a hang, or an allocation sized from a claim.
//
// FUZZ_ITERS sets how many inputs (default 20000); FUZZ_SEED replays a run.
import assert from "node:assert/strict";
import { readFileSync } from "node:fs";
import { test } from "node:test";

import { Cursor } from "../src/cursor.ts";
import { ProtocolError } from "../src/errors.ts";
import { type JsonObject, parseJson } from "../src/json.ts";
import { decodeBatch, decodeOwner, endsNewest, frameHeader, mergeLatest, splitAcks, takeBatches, cursorFromJson, jsonBytes } from "../src/wire.ts";
import { clientsDir, fromHex } from "./helpers.ts";

const iters = Number(process.env.FUZZ_ITERS ?? 20000);
let seed = Number(process.env.FUZZ_SEED ?? Date.now() % 0x7fffffff) >>> 0 || 1;
const firstSeed = seed;
function rand(n: number): number {
  // xorshift32
  seed ^= seed << 13;
  seed >>>= 0;
  seed ^= seed >>> 17;
  seed ^= seed << 5;
  seed >>>= 0;
  return seed % n;
}

const fixtures = new URL("fixtures/", clientsDir);
const corpusOf = (name: string): JsonObject => parseJson(readFileSync(new URL(name, fixtures), "utf8")) as JsonObject;

function seeds(): Uint8Array[] {
  const out: Uint8Array[] = [];
  for (const e of Object.values(corpusOf("batch.json"))) out.push(fromHex((e as JsonObject).hex as string));
  const w = corpusOf("wire.json");
  for (const k of ["pcb2", "pcb2_dropped", "pcz2", "pcz2_dropped", "pcz3_dropped", "pcz2_matches", "pcz3_matches", "timed_batches", "append_frame", "append_many_frame", "append_many_acks"]) {
    out.push(fromHex(w[k] as string));
  }
  for (const v of Object.values(w.pcz3_odd as JsonObject)) out.push(fromHex(v as string));
  for (const v of Object.values(corpusOf("go_zstd.json"))) out.push(fromHex(v as string));
  const enc = new TextEncoder();
  for (const v of Object.values(w.responses as JsonObject)) out.push(enc.encode(v as string));
  for (const v of Object.values(w.controls as JsonObject)) out.push(enc.encode(v as string));
  out.push(enc.encode('{"op":"ends","ends":[["w",1,0,5]],"newest":[["w",1],["x",2]]}')); // (Go's seed)
  return out;
}

function mutate(b: Uint8Array, pool: Uint8Array[]): Uint8Array {
  let v = b.slice();
  const rounds = 1 + rand(4);
  for (let r = 0; r < rounds; r++) {
    switch (rand(7)) {
      case 0: // a bit flipped
        if (v.length) v[rand(v.length)] ^= 1 << rand(8);
        break;
      case 1: // a byte set to an edge
        if (v.length) v[rand(v.length)] = [0, 1, 0x7f, 0x80, 0xfe, 0xff][rand(6)];
        break;
      case 2: // cut
        v = v.subarray(0, rand(v.length + 1));
        break;
      case 3: {
        // bytes inserted
        const at = rand(v.length + 1);
        const ins = new Uint8Array(1 + rand(8)).map(() => rand(256));
        const o = new Uint8Array(v.length + ins.length);
        o.set(v.subarray(0, at));
        o.set(ins, at);
        o.set(v.subarray(at), at + ins.length);
        v = o;
        break;
      }
      case 4: {
        // a u32 length grown: claims more than is there
        if (v.length >= 4) {
          const at = rand(v.length - 3);
          new DataView(v.buffer, v.byteOffset).setUint32(at, [0xffffffff, 0x7fffffff, 1 << 24, v.length + 1][rand(4)], true);
        }
        break;
      }
      case 5: {
        // spliced with another seed
        const o = pool[rand(pool.length)];
        const a = v.subarray(0, rand(v.length + 1));
        const b2 = o.subarray(rand(o.length + 1));
        const s = new Uint8Array(a.length + b2.length);
        s.set(a);
        s.set(b2, a.length);
        v = s;
        break;
      }
      default:
        // left: a mutation of the others' count
        break;
    }
  }
  return v;
}

function only(e: unknown, what: string, input: Uint8Array): void {
  if (!(e instanceof ProtocolError)) {
    assert.fail(`${what} threw ${String(e)} (not a ProtocolError) on ${Buffer.from(input).toString("hex").slice(0, 400)} (FUZZ_SEED=${firstSeed})`);
  }
}

function tryAll(input: Uint8Array): void {
  const decoders: [string, (b: Uint8Array) => unknown][] = [
    ["decodeBatch", decodeBatch],
    ["takeBatches", (b) => takeBatches(b, false, new Cursor().set("producer-a", 1700000000123456789n, 43n))],
    ["takeBatches(timed)", (b) => takeBatches(b, true, new Cursor())],
    ["frameHeader", (b) => (b.length >= 13 ? frameHeader(b) : undefined)],
    ["decodeOwner", decodeOwner],
    ["splitAcks", (b) => splitAcks(b, 2)],
    [
      "answers",
      (b) => {
        const d = parseJson(b);
        if (d && typeof d === "object" && !Array.isArray(d)) {
          if ("cursor" in d && d.cursor !== null) cursorFromJson(d.cursor);
          if ("entries" in d) mergeLatest([d, d]);
          if ("newest" in d) endsNewest(d, "w");
          if (Array.isArray(d.entries) && d.entries.length) jsonBytes((d.entries[0] as never[])[0]);
        }
      },
    ],
  ];
  for (const [what, f] of decoders) {
    try {
      f(input);
    } catch (e) {
      only(e, what, input);
    }
  }
}

test(`fuzz: every decoder of a node's bytes reads or refuses mutations of the corpus (${iters} inputs)`, () => {
  const pool = seeds();
  for (const s of pool) tryAll(s);
  for (let i = 0; i < iters; i++) tryAll(mutate(pool[rand(pool.length)], pool));
});
