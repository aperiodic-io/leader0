// A client moves its appends off a node that stops answering, to the leader that another node
// names (`follows` in the answer to `nodes`): the Follow model (crates/models/src/follow.rs), whose
// rules the comments name, as every SDK does (clients/ARCHITECTURE.md, R21). This is the asking,
// with no clock and no connection of its own; the client asks and moves (Client.#follow).
import { type JsonValue, asU64, isObject } from "./json.ts";
import { K } from "./wire.ts";

// The times of it, in ms: an append unanswered for LATE, and its bytes at 4 MB/s on top, sets off
// a round of asking; the home has ANSWERS to say whom it follows; the next round comes AGAIN
// after, and twice as long each time, to SELDOM, once the append is OFTEN late; a cluster whose
// nodes name no leader is asked nothing for LEADERLESS.
export const LATE = 50;
export const ANSWERS = 25;
export const AGAIN = 25;
export const OFTEN = 200;
export const SELDOM = 400;
export const LEADERLESS = 10_000;

/** How long (ms) an append of `bytes` is out before it is late, as leader0's rpc::deadline gives them. */
export const lateAfter = (bytes: number): number => LATE + bytes / 4000;

/** Whom a node says it follows, and in which term: a node's index here, or null: nobody, or one this client was not given. */
export interface Said {
  leader: number | null;
  term: bigint;
}

/**
 * Whether a client leaves its home, which said `home` (undefined: nothing, or not in time), for a
 * leader of `term` that another node names: the home is silent, follows nobody, or follows a
 * leader of an older term (rules silent, nobody, newer). One that follows a leader as new keeps
 * its appends, however slow (rule by_term).
 */
export const leaves = (home: Said | undefined, term: bigint): boolean => !home || home.leader === null || home.term < term;

/** The asking of one home, a round at a time: whom to ask, what they said, and where to move. Times are ms on any one clock. */
export class Asking {
  readonly n: number;
  readonly home: number;
  /** when the next round begins */
  round = 0;
  /** what the home said last, since when it leaves a question unanswered, and whether one is on its way */
  at: Said | undefined;
  asked: number | undefined;
  out = false;
  #other: number;
  #pause = AGAIN;
  /** the newest leader another named in this round */
  #named: { leader: number; term: bigint } | undefined;
  /** a node said that it follows one, or nobody; one left the field out */
  led = false;
  #none = false;

  constructor(n: number, home: number) {
    this.n = n;
    this.home = home;
    this.#other = home;
  }

  /** The round that ended found a cluster that names no leader. */
  get leaderless(): boolean {
    return this.#none && !this.led;
  }

  /** Begins a round, the oldest append late since `late`: the nodes to ask, the home unless a question to it is on its way, and one other, the next in turn. */
  next(now: number, late: number): number[] {
    const ask: number[] = [];
    if (!this.out) {
      this.asked ??= now;
      this.out = true;
      ask.push(this.home);
    }
    this.#named = undefined; // (what one said in a round before is old by now)
    this.#other = (this.#other + 1) % this.n;
    if (this.#other === this.home) this.#other = (this.#other + 1) % this.n;
    this.#pause = now - late < OFTEN ? AGAIN : Math.min(2 * this.#pause, SELDOM);
    this.round = now + this.#pause;
    ask.push(this.#other);
    return ask;
  }

  /** Takes node i's answer to its question (`ok`: it gave one; undefined: with no such field). */
  said(i: number, ok: boolean, s?: Said): void {
    if (ok && s) this.led = true;
    if (ok && !s) this.#none = true;
    if (i === this.home) {
      this.out = false; // (without an answer: asked again next round, silent since the first)
      if (ok) {
        this.asked = undefined;
        this.at = s;
      }
    } else if (ok && s && s.leader !== null && (!this.#named || s.term > this.#named.term)) {
      this.#named = { leader: s.leader, term: s.term };
    }
  }

  /** The node to move to at `now`. */
  to(now: number): number | undefined {
    const to = this.#named;
    if (!to || to.leader === this.home) return undefined;
    let home = this.at;
    if (this.asked !== undefined) {
      if (now < this.asked + ANSWERS) return undefined; // (it has time yet)
      if (home && to.term < home.term) return undefined; // (it said better before it fell silent: the other is behind)
      home = undefined;
    }
    return leaves(home, to.term) ? to.leader : undefined;
  }

  /** When there is something to do though no node says a thing: the home's time to answer is over, or the round is. */
  wake(now: number): number {
    const silent = this.asked === undefined ? 0 : this.asked + ANSWERS;
    return silent > now ? Math.min(silent, this.round) : this.round;
  }
}

/** Whom node i's answer names, by its index in `addrs`. One not among them, or that is no node of the answer's, is nobody's to move to: read as nobody. */
export function followsOf(i: number, addrs: readonly string[], doc: JsonValue): Said | undefined {
  if (!isObject(doc) || doc.op !== "nodes" || !isObject(doc.follows)) return undefined;
  const f = doc.follows;
  const term = asU64(f.term);
  if (term === undefined) return undefined;
  const id = asU64(f.leader);
  const m = Array.isArray(doc.nodes) ? doc.nodes.find((x) => isObject(x) && id !== undefined && x.id === id) : undefined;
  if (!isObject(m) || typeof m.addr !== "string") return { leader: null, term };
  const at = m.addr === "" ? i : addrs.indexOf(m.addr); // ("": the node itself, under its config's list)
  return { leader: at < 0 ? null : at, term };
}

/** The stream of an append's (first) batch (u8 copies | 4 bytes of magic | u16 length | its name ...), its length before it in an AppendMany: empty if it does not read. */
export function streamOf(kind: number, body: Uint8Array): string {
  const b = kind === K.AppendMany ? body.subarray(4) : body;
  return b.length < 7 ? "" : new TextDecoder().decode(b.subarray(7, 7 + b[5] + 256 * b[6]));
}
