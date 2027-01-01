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

/** A cursor's fold mark: the sequence of an entry that says its epoch, and every lower one of the writer it does not name, is read to its end. */
export const FOLDED = 2n ** 64n - 1n;

/** Where `c` reads log (writer, epoch) from: its entry; for one it does not name, for good (`FOLDED`) if a later epoch of the writer is a mark, else its start (0). */
const readsFrom = (c: Cursor, writer: string, epoch: bigint): bigint => {
  const named = c.get(writer, epoch);
  if (named !== undefined) return named;
  return c.entries().some((x) => x.writer === writer && x.epoch > epoch && x.seq === FOLDED) ? FOLDED : 0n;
};

/**
 * `c` in the fewest entries that read as it does (Rust's `normal`, Go's `normalPosition`): per
 * writer with a mark (its highest folded epoch), none below its floor (the lowest epoch below
 * the mark it names short of its end, or else the mark), no other folded one below the mark, and
 * none at its start above the mark.
 */
export function normalPosition(c: Cursor): Cursor {
  const marks = new Map<string, bigint>();
  for (const e of c) if (e.seq === FOLDED && !((marks.get(e.writer) ?? -1n) >= e.epoch)) marks.set(e.writer, e.epoch);
  const floors = new Map(marks);
  for (const e of c) {
    const m = marks.get(e.writer);
    if (m !== undefined && e.seq !== FOLDED && e.epoch < m && e.epoch < floors.get(e.writer)!) floors.set(e.writer, e.epoch);
  }
  const out = new Cursor();
  for (const e of c) {
    const f = floors.get(e.writer);
    const m = marks.get(e.writer);
    const below = f !== undefined && e.epoch < f;
    const unread = e.seq === 0n && (m === undefined || e.epoch > m);
    const marked = e.seq === FOLDED && m !== undefined && e.epoch < m;
    if (!below && !unread && !marked) out.set(e.writer, e.epoch, e.seq);
  }
  return out;
}

/**
 * Two commits of a group's position as one (Rust's `join_positions`, Go's `joinPositions`; the
 * Resume model's rule A): the higher generation's whole; of one generation, per writer log the
 * further of where each reads it from, in its normal form. A pointwise max: the same whatever
 * the order.
 */
export function joinPositions(ga: bigint, a: Cursor, gb: bigint, b: Cursor): { generation: bigint; cursor: Cursor } {
  if (ga !== gb) return { generation: ga > gb ? ga : gb, cursor: normalPosition(ga > gb ? a : b) };
  const out = new Cursor();
  for (const c of [a, b]) {
    for (const e of c) {
      const x = readsFrom(a, e.writer, e.epoch);
      const y = readsFrom(b, e.writer, e.epoch);
      out.set(e.writer, e.epoch, x > y ? x : y);
    }
  }
  return { generation: ga, cursor: normalPosition(out) };
}
