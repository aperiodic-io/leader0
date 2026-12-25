// Writes clients/conformance/damaged.json: damaged batches, frames and answers every client's
// decoders refuse (a Protocol error, nothing else), made from the golden corpus. Where damage
// would only fail the checksum, the checksum is written again over it, so the damage reaches the
// check behind it. Run: node scripts/damaged.ts (the file is regenerated whole; the entries are
// deterministic).
import { readFileSync, writeFileSync } from "node:fs";

import { crc32c } from "../src/crc32c.ts";

const root = new URL("../../", import.meta.url);
const hex = (b: Uint8Array): string => Buffer.from(b).toString("hex");
const un = (h: string): Uint8Array => Uint8Array.from(Buffer.from(h, "hex"));
const batches = JSON.parse(readFileSync(new URL("fixtures/batch.json", root), "utf8")) as Record<string, { hex: string }>;
const wire = JSON.parse(readFileSync(new URL("fixtures/wire.json", root), "utf8")) as Record<string, string>;

/** b with its trailing CRC-32C written again. */
function recrc(b: Uint8Array): Uint8Array {
  const v = b.slice();
  new DataView(v.buffer).setUint32(v.length - 4, crc32c(v, 0, v.length - 4), true);
  return v;
}
const u16 = (b: Uint8Array, at: number, x: number): Uint8Array => {
  const v = b.slice();
  new DataView(v.buffer).setUint16(at, x, true);
  return v;
};
const u32 = (b: Uint8Array, at: number, x: number): Uint8Array => {
  const v = b.slice();
  new DataView(v.buffer).setUint32(at, x, true);
  return v;
};
const insert = (b: Uint8Array, at: number, x: Uint8Array): Uint8Array => {
  const v = new Uint8Array(b.length + x.length);
  v.set(b.subarray(0, at));
  v.set(x, at);
  v.set(b.subarray(at), at + x.length);
  return v;
};

type Kind = "batch" | "batches" | "timed_batches" | "frame_header" | "acks" | "owner";
const out: { name: string; kind: Kind; n?: number; why: string; hex: string }[] = [];
const add = (name: string, kind: Kind, why: string, b: Uint8Array, n?: number): void => {
  out.push({ name, kind, ...(n === undefined ? {} : { n }), why, hex: hex(b) });
};

for (const fmt of ["PCB4", "PCZ6", "PCZ7"]) {
  const b = un(batches[fmt].hex);
  const sl = new DataView(b.buffer).getUint16(4, true);
  const wl = new DataView(b.buffer).getUint16(6 + sl, true);
  const epochAt = 8 + sl + wl;
  const countAt = epochAt + 16;
  add(`${fmt} cut to 31 bytes`, "batch", "shorter than any batch", b.subarray(0, 31));
  add(`${fmt} cut before its crc`, "batch", "its checksum is not of what is there", b.subarray(0, b.length - 1));
  add(`${fmt} a bit flipped in its payload`, "batch", "checksum", (() => { const v = b.slice(); v[b.length - 6] ^= 1; return v; })());
  add(`${fmt} its crc flipped`, "batch", "checksum", (() => { const v = b.slice(); v[b.length - 1] ^= 0x80; return v; })());
  add(`${fmt} magic PCB9`, "batch", "a magic no reader takes", recrc((() => { const v = b.slice(); v.set([0x50, 0x43, 0x42, 0x39]); return v; })()));
  for (const old of ["PCB1", "PCB2", "PCB3", "PCZ2", "PCZ3", "PCZ4", "PCZ5"]) {
    add(`${fmt} magic ${old}`, "batch", "a format before 4", recrc((() => { const v = b.slice(); v.set(Buffer.from(old)); return v; })()));
  }
  add(`${fmt} a byte after its events`, "batch", "trailing bytes, checksum right", recrc(insert(b, b.length - 4, Uint8Array.of(0))));
  add(`${fmt} an empty stream name`, "batch", "a name of 0 bytes", recrc(u16(b, 4, 0)));
  add(`${fmt} a stream name longer than the batch`, "batch", "a claimed length past the bytes", recrc(u16(b, 4, 0xffff)));
  add(`${fmt} a count of 0`, "batch", "a batch of no events", recrc(u32(b, countAt, 0)));
  add(`${fmt} a count of 65537`, "batch", "more events than a batch holds, refused before anything is sized", recrc(u32(b, countAt, 65537)));
  add(`${fmt} a count past its events`, "batch", "events cut short", recrc(u32(b, countAt, new DataView(b.buffer).getUint32(countAt, true) + 1)));
  const seq = recrc((() => { const v = b.slice(); new DataView(v.buffer).setBigUint64(epochAt + 8, 0xffffffffffffffffn, true); return v; })());
  add(`${fmt} sequences past 2^64`, "batch", "first_seq + count overflows", seq);
}
for (const fmt of ["PCZ6", "PCZ7"]) {
  const b = un(batches[fmt].hex);
  // (the u32 raw_len follows the PCB4-shaped header)
  const sl = new DataView(b.buffer).getUint16(4, true);
  const wl = new DataView(b.buffer).getUint16(6 + sl, true);
  const rawAt = 8 + sl + wl + 16 + 4 + 8;
  const raw = new DataView(b.buffer).getUint32(rawAt, true);
  add(`${fmt} raw length one more than its events`, "batch", "the payloads' sum is not the raw length", recrc(u32(b, rawAt, raw + 1)));
  add(`${fmt} its block cut by a byte`, "batch", "the block's length is not what is there", recrc(insert(b.subarray(0, b.length - 5), b.length - 5, b.subarray(b.length - 4))));
}
for (const [name, h] of Object.entries(wire.pcz3_odd as unknown as Record<string, string>)) {
  add(`PCZ7 ${name}`, "batch", "not one standard zstd frame of its length", un(h));
}

const pcb = un(wire.pcb2);
const body = new Uint8Array(4 + pcb.length);
new DataView(body.buffer).setUint32(0, pcb.length, true);
body.set(pcb, 4);
add("a Batches body cut inside its batch", "batches", "a batch cut short", body.subarray(0, body.length - 3));
add("a Batches body whose length claims more", "batches", "a claimed length past the bytes", u32(body, 0, pcb.length + 1));
add("a Batches body with 2 bytes after it", "batches", "bytes after the batches", insert(body, body.length, Uint8Array.of(0, 0)));
add("a Batches body of a damaged batch", "batches", "checksum", (() => { const v = body.slice(); v[10] ^= 1; return v; })());

const timed = un(wire.timed_batches);
for (const cut of [0, 3, 4, 11, 20, timed.length - 1]) add(`timed batches cut to ${cut}`, "timed_batches", "cut short", timed.subarray(0, cut));
add("timed batches claiming more times than bytes", "timed_batches", "a claimed count past the bytes", u32(timed, 0, 0xffffffff));
add("timed batches with one time too few", "timed_batches", "not one batch for each time", u32(timed, 0, 1));
add("timed batches with a byte after them", "timed_batches", "bytes after the batches", insert(timed, timed.length, Uint8Array.of(0)));

const header = (n: number): Uint8Array => u32(new Uint8Array(13), 0, n);
add("a frame of length 8", "frame_header", "shorter than kind and req_id", header(8));
add("a frame of length 0", "frame_header", "shorter than kind and req_id", header(0));
add("a frame of 16 MiB + 1", "frame_header", "longer than a frame may be", header((16 << 20) + 1));
add("a frame of length 2^32-1", "frame_header", "longer than a frame may be", header(0xffffffff));

const acks = un(wire.append_many_acks_11);
add("acks of 3 appends for 2", "acks", "not one ack of 10 bytes for each append", acks, 3);
add("acks cut by a byte", "acks", "not one ack of 10 bytes for each append", acks.subarray(0, 19), 2);
add("acks with a byte after them", "acks", "not one ack of 10 bytes for each append", insert(acks, acks.length, Uint8Array.of(0)), 2);
const byId = un(wire.append_many_acks);
const one = byId.length / 2;
add("acks by id of 3 appends for 2", "acks", "not one ack for each append", byId, 3);
add("acks by id cut by a byte", "acks", "an ack cut short", byId.subarray(0, byId.length - 1), 2);
add("acks by id with a byte after them", "acks", "bytes after the acks", insert(byId, byId.length, Uint8Array.of(0)), 2);
add("an ack by id cut in its head", "acks", "an ack cut short", byId.subarray(0, 7), 1);
add("an ack by id whose count claims a node more", "acks", "a claimed count past the bytes", u16(byId.subarray(0, one), 6, 4), 1);
add("an ack by id whose count claims a node less", "acks", "bytes after the ack", u16(byId.subarray(0, one), 6, 2), 1);
add("an ack by id with its ids out of order", "acks", "ids not in ascending order", u32(byId.subarray(0, one), 12, 41), 1);
add("an ack by id with an id twice", "acks", "ids not in ascending order", u32(byId.subarray(0, one), 12, 40), 1);
add("an ack by id of no status", "acks", "no status", (() => { const v = byId.slice(0, one); v[0] = 0x85; return v; })(), 1);
add("an ack of no status", "acks", "no status", (() => { const v = acks.slice(0, 10); v[0] = 5; return v; })(), 1);

const owner = Uint8Array.of(2, 0, 0, 0, 0x7b, 0x7d);
add("an owner's answer cut before its head's length", "owner", "cut short", owner.subarray(0, 3));
add("an owner's head length past its bytes", "owner", "a claimed length past the bytes", u32(owner, 0, 3));

const header_ = {
  "//": "Damaged bytes every client's decoders refuse with a Protocol error and nothing else (clients/ARCHITECTURE.md R14). Generated by clients/typescript/scripts/damaged.ts from clients/fixtures; regenerated whole. kind: batch (a batch alone), batches (a Batches body), timed_batches (a TimedBatches body), frame_header (13 bytes), acks (an AppendMany answer for n appends), owner (an Owner frame's body).",
  entries: out,
};
writeFileSync(new URL("conformance/damaged.json", root), JSON.stringify(header_, null, 2) + "\n");
console.log(`${out.length} damaged entries`);
