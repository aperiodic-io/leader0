// Little-endian bytes: a growable writer, and reads off a view.

const enc = new TextEncoder();
const strictDec = new TextDecoder("utf-8", { fatal: true });

export const utf8 = (s: string): Uint8Array => enc.encode(s);

/** UTF-8 bytes to a string; invalid UTF-8 throws (a TypeError the callers turn into theirs). */
export const fromUtf8 = (b: Uint8Array): string => strictDec.decode(b);

/** A value as bytes: a string is its UTF-8. */
export const asBytes = (v: Uint8Array | string | undefined): Uint8Array =>
  v === undefined ? new Uint8Array() : typeof v === "string" ? enc.encode(v) : v;

/** A growable buffer of little-endian fields. */
export class Writer {
  buf: Uint8Array;
  view: DataView;
  len = 0;

  constructor(cap = 256) {
    this.buf = new Uint8Array(cap);
    this.view = new DataView(this.buf.buffer);
  }

  private reserve(n: number): void {
    if (this.len + n <= this.buf.length) return;
    let cap = this.buf.length * 2;
    while (cap < this.len + n) cap *= 2;
    const b = new Uint8Array(cap);
    b.set(this.buf.subarray(0, this.len));
    this.buf = b;
    this.view = new DataView(b.buffer);
  }

  u8(v: number): this {
    this.reserve(1);
    this.buf[this.len++] = v;
    return this;
  }
  u16(v: number): this {
    this.reserve(2);
    this.view.setUint16(this.len, v, true);
    this.len += 2;
    return this;
  }
  u32(v: number): this {
    this.reserve(4);
    this.view.setUint32(this.len, v, true);
    this.len += 4;
    return this;
  }
  u64(v: bigint): this {
    this.reserve(8);
    this.view.setBigUint64(this.len, v, true);
    this.len += 8;
    return this;
  }
  bytes(b: Uint8Array): this {
    this.reserve(b.length);
    this.buf.set(b, this.len);
    this.len += b.length;
    return this;
  }
  /** The bytes written (a view of the buffer). */
  done(): Uint8Array {
    return this.buf.subarray(0, this.len);
  }
}

export const view = (b: Uint8Array): DataView => new DataView(b.buffer, b.byteOffset, b.byteLength);

/** A u64 from a number or a bigint, refused outside 0..2^64-1 or not whole. */
export function u64(v: bigint | number, what: string): bigint {
  const b = typeof v === "bigint" ? v : Number.isSafeInteger(v) ? BigInt(v) : -1n;
  if (b < 0n || b > 0xffffffffffffffffn) throw new RangeError(`leader0: ${what} is not a u64: ${v}`);
  return b;
}

export function concat(parts: Uint8Array[]): Uint8Array {
  let n = 0;
  for (const p of parts) n += p.length;
  const out = new Uint8Array(n);
  let at = 0;
  for (const p of parts) {
    out.set(p, at);
    at += p.length;
  }
  return out;
}

/** Bytes compared as Rust's Vec<u8> orders them: lexicographically, a prefix first. */
export function compare(a: Uint8Array, b: Uint8Array): number {
  const n = Math.min(a.length, b.length);
  for (let i = 0; i < n; i++) if (a[i] !== b[i]) return a[i] < b[i] ? -1 : 1;
  return a.length - b.length;
}
