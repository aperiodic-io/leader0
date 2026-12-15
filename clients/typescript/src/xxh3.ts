// XXH3 64 and 128 (seed 0, the default secret), the scalar path of the reference implementation
// (xxhash 0.8, BSD-2-Clause, Yann Collet), as clients/c/src/xxh3.c ports it: every SDK picks a
// stream's node by xxh3_64 of its name and keys a dedup id over 1024 bytes by its xxh3_128
// (wire.json's vectors pin both). 64-bit arithmetic in bigint, masked.

import { asBytes } from "./bytes.ts";

const M = 0xffffffffffffffffn;
const P32_1 = 0x9e3779b1n;
const P32_2 = 0x85ebca77n;
const P32_3 = 0xc2b2ae3dn;
const P64_1 = 0x9e3779b185ebca87n;
const P64_2 = 0xc2b2ae3d27d4eb4fn;
const P64_3 = 0x165667b19e3779f9n;
const P64_4 = 0x85ebca77c2b2ae63n;
const P64_5 = 0x27d4eb2f165667c5n;
const PMX1 = 0x165667919e3779f9n;
const PMX2 = 0x9fb21c651e98df25n;

const K = Uint8Array.from([
  0xb8, 0xfe, 0x6c, 0x39, 0x23, 0xa4, 0x4b, 0xbe, 0x7c, 0x01, 0x81, 0x2c, 0xf7, 0x21, 0xad, 0x1c, 0xde, 0xd4, 0x6d, 0xe9,
  0x83, 0x90, 0x97, 0xdb, 0x72, 0x40, 0xa4, 0xa4, 0xb7, 0xb3, 0x67, 0x1f, 0xcb, 0x79, 0xe6, 0x4e, 0xcc, 0xc0, 0xe5, 0x78,
  0x82, 0x5a, 0xd0, 0x7d, 0xcc, 0xff, 0x72, 0x21, 0xb8, 0x08, 0x46, 0x74, 0xf7, 0x43, 0x24, 0x8e, 0xe0, 0x35, 0x90, 0xe6,
  0x81, 0x3a, 0x26, 0x4c, 0x3c, 0x28, 0x52, 0xbb, 0x91, 0xc3, 0x00, 0xcb, 0x88, 0xd0, 0x65, 0x8b, 0x1b, 0x53, 0x2e, 0xa3,
  0x71, 0x64, 0x48, 0x97, 0xa2, 0x0d, 0xf9, 0x4e, 0x38, 0x19, 0xef, 0x46, 0xa9, 0xde, 0xac, 0xd8, 0xa8, 0xfa, 0x76, 0x3f,
  0xe3, 0x9c, 0x34, 0x3f, 0xf9, 0xdc, 0xbb, 0xc7, 0xc7, 0x0b, 0x4f, 0x1d, 0x8a, 0x51, 0xe0, 0x4b, 0xcd, 0xb4, 0x59, 0x31,
  0xc8, 0x9f, 0x7e, 0xc9, 0xd9, 0x78, 0x73, 0x64, 0xea, 0xc5, 0xac, 0x83, 0x34, 0xd3, 0xeb, 0xc3, 0xc5, 0x81, 0xa0, 0xff,
  0xfa, 0x13, 0x63, 0xeb, 0x17, 0x0d, 0xdd, 0x51, 0xb7, 0xf0, 0xda, 0x49, 0xd3, 0x16, 0x55, 0x26, 0x29, 0xd4, 0x68, 0x9e,
  0x2b, 0x16, 0xbe, 0x58, 0x7d, 0x47, 0xa1, 0xfc, 0x8f, 0xf8, 0xb8, 0xd1, 0x7a, 0xd0, 0x31, 0xce, 0x45, 0xcb, 0x3a, 0x8f,
  0x95, 0x16, 0x04, 0x28, 0xaf, 0xd7, 0xfb, 0xca, 0xbb, 0x4b, 0x40, 0x7e,
]);
const KV = new DataView(K.buffer);

const k64 = (off: number): bigint => KV.getBigUint64(off, true);
const k32 = (off: number): bigint => BigInt(KV.getUint32(off, true));

const rotl64 = (x: bigint, r: bigint): bigint => ((x << r) | (x >> (64n - r))) & M;
const rotl32 = (x: number, r: number): number => ((x << r) | (x >>> (32 - r))) >>> 0;
const swap32 = (x: number): number =>
  (((x & 0xff) << 24) | ((x & 0xff00) << 8) | ((x >>> 8) & 0xff00) | (x >>> 24)) >>> 0;

const swapBuf = new DataView(new ArrayBuffer(8));
function swap64(x: bigint): bigint {
  swapBuf.setBigUint64(0, x, true);
  return swapBuf.getBigUint64(0, false);
}

function fold64(a: bigint, b: bigint): bigint {
  const p = a * b;
  return (p & M) ^ (p >> 64n);
}

function xxh64Avalanche(h: bigint): bigint {
  h ^= h >> 33n;
  h = (h * P64_2) & M;
  h ^= h >> 29n;
  h = (h * P64_3) & M;
  return h ^ (h >> 32n);
}

function avalanche(h: bigint): bigint {
  h ^= h >> 37n;
  h = (h * PMX1) & M;
  return h ^ (h >> 32n);
}

function rrmxmx(h: bigint, len: bigint): bigint {
  h ^= rotl64(h, 49n) ^ rotl64(h, 24n);
  h = (h * PMX2) & M;
  h ^= ((h >> 35n) + len) & M;
  h = (h * PMX2) & M;
  return h ^ (h >> 28n);
}

class Input {
  readonly v: DataView;
  constructor(b: Uint8Array) {
    this.v = new DataView(b.buffer, b.byteOffset, b.byteLength);
  }
  r64(off: number): bigint {
    return this.v.getBigUint64(off, true);
  }
  r32(off: number): bigint {
    return BigInt(this.v.getUint32(off, true));
  }
}

function mix16(i: Input, at: number, sec: number): bigint {
  return fold64(i.r64(at) ^ k64(sec), i.r64(at + 8) ^ k64(sec + 8));
}

// ---- inputs over 240 bytes: stripes of 64 into 8 accumulators ----

function acc512(acc: bigint[], i: Input, at: number, sec: number): void {
  for (let k = 0; k < 8; k++) {
    const v = i.r64(at + 8 * k);
    const x = v ^ k64(sec + 8 * k);
    acc[k ^ 1] = (acc[k ^ 1] + v) & M;
    acc[k] = (acc[k] + (x & 0xffffffffn) * (x >> 32n)) & M;
  }
}

function scramble(acc: bigint[], sec: number): void {
  for (let k = 0; k < 8; k++) {
    let a = acc[k];
    a ^= a >> 47n;
    a ^= k64(sec + 8 * k);
    acc[k] = (a * P32_1) & M;
  }
}

function longAcc(i: Input, len: number): bigint[] {
  const acc = [P32_3, P64_1, P64_2, P64_3, P64_4, P32_2, P64_5, P32_1];
  const stripes = (K.length - 64) / 8;
  const block = 64 * stripes;
  const blocks = Math.floor((len - 1) / block);
  for (let n = 0; n < blocks; n++) {
    for (let s = 0; s < stripes; s++) acc512(acc, i, n * block + 64 * s, 8 * s);
    scramble(acc, K.length - 64);
  }
  const last = Math.floor((len - 1 - block * blocks) / 64);
  for (let s = 0; s < last; s++) acc512(acc, i, blocks * block + 64 * s, 8 * s);
  acc512(acc, i, len - 64, K.length - 64 - 7);
  return acc;
}

function merge(acc: bigint[], sec: number, start: bigint): bigint {
  let r = start;
  for (let k = 0; k < 4; k++) {
    r = (r + fold64(acc[2 * k] ^ k64(sec + 16 * k), acc[2 * k + 1] ^ k64(sec + 16 * k + 8))) & M;
  }
  return avalanche(r);
}

/** XXH3-64 of the bytes (a string: its UTF-8), seed 0. */
export function xxh3_64(data: Uint8Array | string): bigint {
  const b = asBytes(data);
  const len = b.length;
  const L = BigInt(len);
  const i = new Input(b);
  if (len === 0) return xxh64Avalanche(k64(56) ^ k64(64));
  if (len <= 3) {
    const c = ((b[0] << 16) | (b[len >> 1] << 24) | b[len - 1] | (len << 8)) >>> 0;
    return xxh64Avalanche(BigInt(c) ^ (k32(0) ^ k32(4)));
  }
  if (len <= 8) {
    const in64 = i.r32(len - 4) + (i.r32(0) << 32n);
    return rrmxmx(in64 ^ (k64(8) ^ k64(16)), L);
  }
  if (len <= 16) {
    const lo = i.r64(0) ^ (k64(24) ^ k64(32));
    const hi = i.r64(len - 8) ^ (k64(40) ^ k64(48));
    return avalanche((L + swap64(lo) + hi + fold64(lo, hi)) & M);
  }
  if (len <= 128) {
    let acc = (L * P64_1) & M;
    if (len > 32) {
      if (len > 64) {
        if (len > 96) acc += mix16(i, 48, 96) + mix16(i, len - 64, 112);
        acc += mix16(i, 32, 64) + mix16(i, len - 48, 80);
      }
      acc += mix16(i, 16, 32) + mix16(i, len - 32, 48);
    }
    acc += mix16(i, 0, 0) + mix16(i, len - 16, 16);
    return avalanche(acc & M);
  }
  if (len <= 240) {
    let acc = (L * P64_1) & M;
    const rounds = Math.floor(len / 16);
    for (let k = 0; k < 8; k++) acc += mix16(i, 16 * k, 16 * k);
    acc = avalanche(acc & M);
    for (let k = 8; k < rounds; k++) acc += mix16(i, 16 * k, 16 * (k - 8) + 3);
    acc += mix16(i, len - 16, 136 - 17);
    return avalanche(acc & M);
  }
  return merge(longAcc(i, len), 11, (L * P64_1) & M);
}

interface U128 {
  lo: bigint;
  hi: bigint;
}

function mix32(acc: U128, i: Input, a: number, b: number, sec: number): void {
  acc.lo = (acc.lo + mix16(i, a, sec)) & M;
  acc.lo ^= (i.r64(b) + i.r64(b + 8)) & M;
  acc.hi = (acc.hi + mix16(i, b, sec + 16)) & M;
  acc.hi ^= (i.r64(a) + i.r64(a + 8)) & M;
}

function finish128(acc: U128, L: bigint): U128 {
  const l = (acc.lo + acc.hi) & M;
  const h = (acc.lo * P64_1 + acc.hi * P64_4 + L * P64_2) & M;
  return { lo: avalanche(l), hi: (M + 1n - avalanche(h)) & M };
}

/** XXH3-128 of the bytes, seed 0: its low and high 64 bits. */
export function xxh3_128(data: Uint8Array | string): U128 {
  const b = asBytes(data);
  const len = b.length;
  const L = BigInt(len);
  const i = new Input(b);
  if (len === 0) return { lo: xxh64Avalanche(k64(64) ^ k64(72)), hi: xxh64Avalanche(k64(80) ^ k64(88)) };
  if (len <= 3) {
    const cl = ((b[0] << 16) | (b[len >> 1] << 24) | b[len - 1] | (len << 8)) >>> 0;
    const ch = rotl32(swap32(cl), 13);
    return {
      lo: xxh64Avalanche(BigInt(cl) ^ (k32(0) ^ k32(4))),
      hi: xxh64Avalanche(BigInt(ch) ^ (k32(8) ^ k32(12))),
    };
  }
  if (len <= 8) {
    const in64 = i.r32(0) + (i.r32(len - 4) << 32n);
    const keyed = in64 ^ (k64(16) ^ k64(24));
    const p = keyed * ((P64_1 + (L << 2n)) & M);
    let lo = p & M;
    let hi = p >> 64n;
    hi = (hi + ((lo << 1n) & M)) & M;
    lo ^= hi >> 3n;
    lo ^= lo >> 35n;
    lo = (lo * PMX2) & M;
    lo ^= lo >> 28n;
    return { lo, hi: avalanche(hi) };
  }
  if (len <= 16) {
    const bl = k64(32) ^ k64(40);
    const bh = k64(48) ^ k64(56);
    const ilo = i.r64(0);
    let ihi = i.r64(len - 8);
    const p = (ilo ^ ihi ^ bl) * P64_1;
    let mlo = p & M;
    let mhi = p >> 64n;
    mlo = (mlo + ((L - 1n) << 54n)) & M;
    ihi ^= bh;
    mhi = (mhi + ihi + (ihi & 0xffffffffn) * (P32_2 - 1n)) & M;
    mlo ^= swap64(mhi);
    const h = mlo * P64_2;
    const hlo = h & M;
    const hhi = ((h >> 64n) + mhi * P64_2) & M;
    return { lo: avalanche(hlo), hi: avalanche(hhi) };
  }
  if (len <= 128) {
    const acc = { lo: (L * P64_1) & M, hi: 0n };
    if (len > 32) {
      if (len > 64) {
        if (len > 96) mix32(acc, i, 48, len - 64, 96);
        mix32(acc, i, 32, len - 48, 64);
      }
      mix32(acc, i, 16, len - 32, 32);
    }
    mix32(acc, i, 0, len - 16, 0);
    return finish128(acc, L);
  }
  if (len <= 240) {
    const acc = { lo: (L * P64_1) & M, hi: 0n };
    const rounds = Math.floor(len / 32);
    for (let k = 0; k < 4; k++) mix32(acc, i, 32 * k, 32 * k + 16, 32 * k);
    acc.lo = avalanche(acc.lo);
    acc.hi = avalanche(acc.hi);
    for (let k = 4; k < rounds; k++) mix32(acc, i, 32 * k, 32 * k + 16, 3 + 32 * (k - 4));
    mix32(acc, i, len - 16, len - 32, 136 - 17 - 16);
    return finish128(acc, L);
  }
  const acc = longAcc(i, len);
  return { lo: merge(acc, 11, (L * P64_1) & M), hi: merge(acc, K.length - 64 - 11, M ^ ((L * P64_2) & M)) };
}

/** The most bytes a dedup id travels as itself (proto's MAX_KEY). */
export const MAX_KEY = 1024;

/**
 * A dedup id as it travels (every SDK's dedup_key): itself up to 1024 bytes (an empty id stays
 * empty: never deduplicated), a longer one its 16-byte xxh3-128 (low half first, little-endian).
 */
export function dedupKey(id: Uint8Array | string): Uint8Array {
  const b = asBytes(id);
  if (b.length <= MAX_KEY) return b.slice();
  const { lo, hi } = xxh3_128(b);
  const out = new Uint8Array(16);
  const v = new DataView(out.buffer);
  v.setBigUint64(0, lo, true);
  v.setBigUint64(8, hi, true);
  return out;
}
