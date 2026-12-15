// JSON for the nodes' answers: a parser that keeps every whole number exact (a bigint: epochs
// and sequences are u64, past what a double holds), and the readers of the shapes serde writes.

import { ProtocolError } from "./errors.ts";
import { fromUtf8 } from "./bytes.ts";

export type JsonValue = null | boolean | bigint | number | string | JsonValue[] | JsonObject;
export interface JsonObject {
  [key: string]: JsonValue;
}

const MAX_DEPTH = 64;

class Parser {
  i = 0;
  readonly s: string;
  constructor(s: string) {
    this.s = s;
  }

  fail(what: string): never {
    throw new ProtocolError(`leader0: JSON that does not read: ${what} at ${this.i}`);
  }

  ws(): void {
    for (;;) {
      const c = this.s.charCodeAt(this.i);
      if (c === 0x20 || c === 0x0a || c === 0x0d || c === 0x09) this.i++;
      else return;
    }
  }

  value(depth: number): JsonValue {
    this.ws();
    const c = this.s[this.i];
    switch (c) {
      case "{":
        return this.object(depth);
      case "[":
        return this.array(depth);
      case '"':
        return this.string();
      case "t":
        return this.word("true", true);
      case "f":
        return this.word("false", false);
      case "n":
        return this.word("null", null);
      default:
        return this.number();
    }
  }

  word<T>(w: string, v: T): T {
    if (this.s.startsWith(w, this.i)) {
      this.i += w.length;
      return v;
    }
    return this.fail("a bad literal");
  }

  /** a container at `depth` (0: the outermost): at most MAX_DEPTH of them nested */
  deeper(depth: number): void {
    if (depth >= MAX_DEPTH) this.fail("too deep");
  }

  object(depth: number): JsonObject {
    this.deeper(depth);
    const o: JsonObject = Object.create(null) as JsonObject;
    this.i++;
    this.ws();
    if (this.s[this.i] === "}") {
      this.i++;
      return o;
    }
    for (;;) {
      this.ws();
      if (this.s[this.i] !== '"') this.fail("a key that is no string");
      const k = this.string();
      this.ws();
      if (this.s[this.i++] !== ":") this.fail("no colon");
      o[k] = this.value(depth + 1);
      this.ws();
      const c = this.s[this.i++];
      if (c === "}") return o;
      if (c !== ",") this.fail("no comma");
    }
  }

  array(depth: number): JsonValue[] {
    this.deeper(depth);
    const a: JsonValue[] = [];
    this.i++;
    this.ws();
    if (this.s[this.i] === "]") {
      this.i++;
      return a;
    }
    for (;;) {
      a.push(this.value(depth + 1));
      this.ws();
      const c = this.s[this.i++];
      if (c === "]") return a;
      if (c !== ",") this.fail("no comma");
    }
  }

  hex4(): number {
    const h = this.s.slice(this.i, this.i + 4);
    if (!/^[0-9a-fA-F]{4}$/.test(h)) this.fail("a bad \\u escape");
    this.i += 4;
    return parseInt(h, 16);
  }

  string(): string {
    this.i++;
    let out = "";
    let from = this.i;
    for (;;) {
      const c = this.s.charCodeAt(this.i);
      if (Number.isNaN(c)) this.fail("an open string");
      if (c === 0x22) {
        out += this.s.slice(from, this.i++);
        return out;
      }
      if (c < 0x20) this.fail("a control character in a string");
      if (c !== 0x5c) {
        this.i++;
        continue;
      }
      out += this.s.slice(from, this.i);
      this.i++;
      const e = this.s[this.i++];
      switch (e) {
        case '"':
        case "\\":
        case "/":
          out += e;
          break;
        case "b":
          out += "\b";
          break;
        case "f":
          out += "\f";
          break;
        case "n":
          out += "\n";
          break;
        case "r":
          out += "\r";
          break;
        case "t":
          out += "\t";
          break;
        case "u":
          out += String.fromCharCode(this.hex4());
          break;
        default:
          this.fail("a bad escape");
      }
      from = this.i;
    }
  }

  number(): bigint | number {
    const m = /^-?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?/.exec(this.s.slice(this.i, this.i + 400));
    if (!m) return this.fail("a bad value");
    this.i += m[0].length;
    return m[2] || m[3] ? Number(m[0]) : BigInt(m[0]);
  }
}

/** Parses one JSON value (UTF-8 bytes or a string): ProtocolError if it is not one. */
export function parseJson(text: Uint8Array | string): JsonValue {
  let s: string;
  try {
    s = typeof text === "string" ? text : fromUtf8(text);
  } catch {
    throw new ProtocolError("leader0: JSON that is not UTF-8");
  }
  const p = new Parser(s);
  const v = p.value(0);
  p.ws();
  if (p.i !== s.length) p.fail("bytes after the value");
  return v;
}

export const isObject = (v: unknown): v is JsonObject =>
  typeof v === "object" && v !== null && !Array.isArray(v);

/** v as a u64, or undefined. */
export function asU64(v: unknown): bigint | undefined {
  return typeof v === "bigint" && v >= 0n && v <= 0xffffffffffffffffn ? v : undefined;
}

/** obj[key] as an object's field, the object itself checked. */
export function field(obj: unknown, key: string): JsonValue | undefined {
  return isObject(obj) ? obj[key] : undefined;
}

/** A JSON string of s, as serde_json writes it (JSON.stringify escapes the same). */
export const jstr = (s: string): string => JSON.stringify(s);

/** A JSON value written back (a checkpoint's state, read): bigints as their digits. */
export function stringify(v: JsonValue): string {
  if (typeof v === "bigint") return v.toString();
  if (Array.isArray(v)) return `[${v.map(stringify).join(",")}]`;
  if (isObject(v)) {
    return `{${Object.keys(v)
      .map((k) => `${jstr(k)}:${stringify(v[k])}`)
      .join(",")}}`;
  }
  return JSON.stringify(v);
}
