// A position in a stream valid on every node: per writer log (writer, epoch), the next sequence
// to read.

import { u64 } from "./bytes.ts";

/** One writer log's entry in a cursor. */
export interface CursorEntry {
  writer: string;
  epoch: bigint;
  seq: bigint;
}

const keyOf = (writer: string, epoch: bigint): string => `${epoch}\u0000${writer}`;

export class Cursor {
  private readonly m = new Map<string, CursorEntry>();

  constructor(entries?: Iterable<CursorEntry>) {
    if (entries) for (const e of entries) this.set(e.writer, e.epoch, e.seq);
  }

  /** How many writer logs it names. */
  get size(): number {
    return this.m.size;
  }

  /** The next sequence of log (writer, epoch), or undefined if it names no such log. */
  get(writer: string, epoch: bigint | number): bigint | undefined {
    return this.m.get(keyOf(writer, u64(epoch, "epoch")))?.seq;
  }

  set(writer: string, epoch: bigint | number, seq: bigint | number): this {
    const e = u64(epoch, "epoch");
    const k = keyOf(writer, e);
    const have = this.m.get(k);
    if (have) have.seq = u64(seq, "seq");
    else this.m.set(k, { writer, epoch: e, seq: u64(seq, "seq") });
    return this;
  }

  /** Its entries, in the order they were first set. */
  entries(): CursorEntry[] {
    return [...this.m.values()].map((e) => ({ ...e }));
  }

  [Symbol.iterator](): Iterator<CursorEntry> {
    return this.entries()[Symbol.iterator]();
  }

  clone(): Cursor {
    return new Cursor(this.m.values());
  }

  clear(): void {
    this.m.clear();
  }

  /** The cursor as its wire JSON: [[writer, epoch, seq], ...], in the order set. */
  toJSON(): [string, string, string][] {
    return this.entries().map((e) => [e.writer, e.epoch.toString(), e.seq.toString()]);
  }
}
