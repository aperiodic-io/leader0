// LZ4 blocks (PCZ2, PCZ4): a decoder that refuses anything but exactly `outLen` bytes, and a
// greedy encoder whose blocks every LZ4 decoder takes (the format's end rules: the last 5 bytes
// are literals, no match starts within the last 12).

/** Decodes exactly outLen bytes from src, or null. */
export function lz4Decode(src: Uint8Array, outLen: number): Uint8Array | null {
  const out = new Uint8Array(outLen);
  const n = src.length;
  if (n === 0) return outLen === 0 ? out : null;
  let ip = 0;
  let op = 0;
  for (;;) {
    if (ip >= n) return null;
    const token = src[ip++];
    let lit = token >> 4;
    if (lit === 15) {
      let x: number;
      do {
        if (ip >= n) return null;
        x = src[ip++];
        lit += x;
        if (lit > outLen) return null;
      } while (x === 255);
    }
    if (lit > n - ip || lit > outLen - op) return null;
    out.set(src.subarray(ip, ip + lit), op);
    ip += lit;
    op += lit;
    if (ip === n) break; // the last sequence: literals alone
    if (n - ip < 2) return null;
    const off = src[ip] | (src[ip + 1] << 8);
    ip += 2;
    if (off === 0 || off > op) return null;
    let ml = token & 15;
    if (ml === 15) {
      let x: number;
      do {
        if (ip >= n) return null;
        x = src[ip++];
        ml += x;
        if (ml > outLen) return null;
      } while (x === 255);
    }
    ml += 4;
    if (ml > outLen - op) return null;
    for (let k = 0; k < ml; k++, op++) out[op] = out[op - off]; // (may overlap)
  }
  return op === outLen ? out : null;
}

const MIN_MATCH = 4;
const LAST_LITERALS = 5;
const MF_LIMIT = 12;

function lengthBytes(out: number[], n: number): void {
  while (n >= 255) {
    out.push(255);
    n -= 255;
  }
  out.push(n);
}

function sequence(out: number[], src: Uint8Array, from: number, to: number, offset: number, match: number): void {
  const lit = to - from;
  const ml = match - MIN_MATCH;
  out.push((Math.min(lit, 15) << 4) | (match ? Math.min(ml, 15) : 0));
  if (lit >= 15) lengthBytes(out, lit - 15);
  for (let k = from; k < to; k++) out.push(src[k]);
  if (!match) return;
  out.push(offset & 0xff, offset >> 8);
  if (ml >= 15) lengthBytes(out, ml - 15);
}

/** An LZ4 block of src. */
export function lz4Encode(src: Uint8Array): Uint8Array {
  const n = src.length;
  const out: number[] = [];
  const table = new Int32Array(1 << 16).fill(-1);
  const read32 = (at: number): number =>
    (src[at] | (src[at + 1] << 8) | (src[at + 2] << 16) | (src[at + 3] << 24)) >>> 0;
  let anchor = 0;
  let ip = 0;
  const matchLimit = n - LAST_LITERALS;
  const mfLimit = n - MF_LIMIT;
  while (ip < mfLimit) {
    const seq = read32(ip);
    const h = Math.imul(seq, 2654435761) >>> 16;
    const ref = table[h];
    table[h] = ip;
    if (ref >= 0 && ip - ref <= 65535 && read32(ref) === seq) {
      let len = MIN_MATCH;
      while (ip + len < matchLimit && src[ref + len] === src[ip + len]) len++;
      sequence(out, src, anchor, ip, ip - ref, len);
      ip += len;
      anchor = ip;
    } else {
      ip++;
    }
  }
  sequence(out, src, anchor, n, 0, 0);
  return Uint8Array.from(out);
}
