// A producer's appends go to their home, and move off one that stops answering to the leader that
// another node names (`follows` in the answer to `nodes`): rule R21 of clients/ARCHITECTURE.md, the
// Follow model (crates/models/src/follow.rs), and what crates/wire/src/client/follow.rs does. Where
// no node says whom it follows, a producer sends as it always did (Producer.flush).

import type { Client, Tries } from "./client.ts";
import { backoffMs, settle } from "./client.ts";
import type { Conn, Frame } from "./conn.ts";
import { type Leader0Error, NotSentError, OldProtocolError, OutcomeUnknownError, ProtocolError, RefusedError, RemoteError, TimeoutError, TransportError } from "./errors.ts";
import { type JsonObject, type JsonValue, asU64, isObject } from "./json.ts";
import { K, ctlStream } from "./wire.ts";

/** How long (ms) a home's appends wait, none of them stored, before it and another node are asked whom they follow; and how long after each ask the next. */
export const LATE = 50;
/** How long (ms) the home is given to answer an ask before it is taken for silent, and a node to say where a stream is before the next is asked too. */
export const ANSWERS = 25;
/** How long (ms) nodes that say nothing of a leader are not asked again. */
export const LEADERLESS = 10_000;

/** Whom a node says it follows: the leader by its index here (undefined: nobody), and its term. */
export interface Said {
  leader: number | undefined;
  term: bigint;
}

/** The node after `last` in turn, of `n`, `but` passed over. */
function turn(last: number, but: number, n: number): number {
  const to = (last + 1) % n;
  return to === but ? (to + 1) % n : to;
}

/** A wait that keeps no process alive: whoever waits for an append does. */
const later = (ms: number, f: () => void): void => void setTimeout(f, Math.max(ms, 0)).unref();

/** Since when a home's appends have waited, none stored by the home (R21; the `late` runs of conformance/follow.json): from the oldest that waits, or the oldest that another node took since the home last stored one, whichever is older; and from no earlier than that store. One that another node took was not stored by the home: counted so, appends that other nodes took never waited LATE, and a frozen home was never left. Those another node took are forgotten when the home moves, and when an append begins with none waiting (`begins`). */
export class Stores {
  /** when the home last stored one */
  home = -Infinity;
  /** since when those another node took since then waited */
  elsewhere = Infinity;
  /** when another node last took one */
  took = Infinity;

  /** An append that waited since `since` was stored at `now`, by the home or by another node. */
  stored(byHome: boolean, since: number, now: number): void {
    if (byHome) [this.home, this.elsewhere, this.took] = [now, Infinity, Infinity];
    else [this.elsewhere, this.took] = [Math.min(this.elsewhere, since), now];
  }

  /** An append begins at `now`, and none waits: those another node took are forgotten once none was taken in the LATE before (kept, the first append after a pause was late at once). */
  begins(now: number): void {
    if (this.took + LATE <= now) this.moved();
  }

  /** The home moves: those another node took are forgotten. */
  moved(): void {
    [this.elsewhere, this.took] = [Infinity, Infinity];
  }

  /** Since when the appends waited, the oldest that waits since `oldest` (undefined: none waits). */
  since(oldest: number | undefined): number | undefined {
    return oldest === undefined ? undefined : Math.max(this.home, Math.min(oldest, this.elsewhere));
  }
}

/**
 * What the asks of one home gave, with no clock and no connection of its own: whom to ask next, and
 * where its appends go. Times are ms on any one clock. Every SDK has it, held to the runs of
 * conformance/follow.json.
 */
export class Asking {
  readonly #home: number;
  #other: number;
  /** when the home was asked last, and whether it answered that in time */
  #asked = -Infinity;
  #answered = false;
  /** what the home said last, and the leader another node named last, each with when */
  #its: { said: Said | undefined; at: number } = { said: undefined, at: -Infinity };
  #named: { leader: number; term: bigint; at: number } | undefined;

  constructor(home: number) {
    this.#home = this.#other = home;
  }

  /** The home is asked at `now`, and one other of the `n` nodes, the next in turn: which. */
  ask(now: number, n: number): number {
    this.#asked = now;
    this.#answered = false;
    return (this.#other = turn(this.#other, this.#home, n));
  }

  /** Node i's answer at `now` to what it was asked at `asked` (undefined: nothing of a leader). */
  said(i: number, asked: number, now: number, said: Said | undefined): void {
    if (i === this.#home) {
      this.#answered ||= asked === this.#asked && now <= asked + ANSWERS;
      this.#its = { said, at: now };
    } else if (said?.leader !== undefined) this.#named = { leader: said.leader, term: said.term, at: now };
  }

  /** When the home is taken for silent (Infinity: it answered). */
  get silentAt(): number {
    return this.#answered ? Infinity : this.#asked + ANSWERS;
  }

  /** The leader that the appends whose home this is since `since` go to at `now`, if they leave. What was said before that is forgotten. */
  to(now: number, since: number): number | undefined {
    const named = this.#named;
    if (!named || named.at < since || named.leader === this.#home) return undefined;
    const { said, at } = this.#its;
    const silent = this.#asked >= since && now >= this.silentAt;
    const worse = said !== undefined && at >= since && (said.leader === undefined || said.term < named.term);
    return silent || worse ? named.leader : undefined;
  }
}

/** The homes whose appends wait at one node, which share its asks. */
interface Waiting {
  homes: Set<Home>;
  asking: Asking;
  /** when the nodes are asked next */
  again: number;
  timer: ReturnType<typeof setTimeout> | undefined;
  /** they are looked at once all that has come in is read */
  due: boolean;
}

/** What the producers of one client share of whom its nodes follow. */
export class Following {
  readonly #c: Client;
  /** when a node last said whom it follows, and when one last said nothing of it */
  #names = -Infinity;
  #nothing = -Infinity;
  /** a node's id -> its index here */
  readonly #ids = new Map<bigint, number>();
  readonly #asks = new Map<number, Waiting>();
  #learns: Promise<void> | undefined;

  constructor(c: Client) {
    this.#c = c;
  }

  /** A node answered where a stream is, with whom it follows or without. */
  heard(follows: boolean): void {
    if (follows) this.#names = performance.now();
    else this.#nothing = performance.now();
  }

  /** The nodes say whom they follow: one did lately, or was the last to answer. */
  leads(): boolean {
    return this.#names > performance.now() - LEADERLESS || (this.#names > -Infinity && this.#names >= this.#nothing);
  }

  /** The nodes are not asked yet: they were lately, and none names a leader. */
  unasked(): boolean {
    return this.#nothing > performance.now() - LEADERLESS && !this.leads();
  }

  /**
   * Where node `m` is here, as node i has it, learnt if it is new (undefined: it does not read). By
   * its id: a node may be known here by another address than the others have. One that is not
   * connected there may have moved, and is looked for at the address it has now.
   */
  member(i: number, m: JsonValue | undefined): number | undefined {
    const id = isObject(m) ? asU64(m.id) : undefined;
    const addr = isObject(m) ? m.addr : undefined;
    if (id === undefined || typeof addr !== "string") return undefined;
    let at = addr === "" ? i : this.#ids.get(id);
    if (at === undefined || (addr !== "" && !this.#c.open(at) && this.#c.addr(at) !== addr)) at = this.#c.learn(addr);
    if (at === undefined) return undefined;
    for (const [k, v] of this.#ids) if (v === at) this.#ids.delete(k);
    this.#ids.set(id, at);
    return at;
  }

  /** Whom node i follows, as its answer `doc` to where a stream is says (undefined: nothing of it). */
  whom(i: number, doc: JsonValue): Said | undefined {
    const f = followsOf(doc);
    if (!f) return undefined;
    const { nodes } = doc as JsonObject;
    const its = asU64(f.leader);
    let leader: number | undefined;
    for (const m of Array.isArray(nodes) ? nodes : []) {
      const at = this.member(i, m);
      if (at !== undefined && its !== undefined && asU64((m as JsonObject).id) === its) leader = at;
    }
    return { leader, term: asU64(f.term)! };
  }

  /** What node i says when asked whom it follows (undefined: it does not answer). A refusal names nobody; and it has nothing to say of a leader, unless some node ever had. */
  async ask(i: number, stream: string): Promise<{ said: Said | undefined } | undefined> {
    try {
      return { said: this.whom(i, await this.#c.ask(i, ctlStream("nodes", stream))) };
    } catch (e) {
      if (!(e instanceof RemoteError || e instanceof ProtocolError)) return undefined;
      if (this.#names === -Infinity) this.heard(false);
      return { said: { leader: undefined, term: 0n } };
    }
  }

  /** Asks where `stream` is, the nodes in turn from `start`, the next once one failed or after ANSWERS without an answer: the first answer. */
  where(stream: string, start: number): Promise<{ node: number; doc: JsonObject }> {
    const n = this.#c.size;
    const q = ctlStream("nodes", stream);
    return new Promise((resolve, reject) => {
      let asked = 0;
      let failed = 0;
      let timer: ReturnType<typeof setTimeout> | undefined;
      const next = (): void => {
        clearTimeout(timer);
        if (asked === n) return;
        const node = (start + asked++) % n;
        timer = setTimeout(next, ANSWERS);
        this.#c.ask(node, q).then(
          (doc) => {
            clearTimeout(timer);
            asked = n;
            resolve({ node, doc });
          },
          (e: unknown) => {
            if (++failed === n) reject(e as Error);
            next();
          },
        );
      };
      next();
    });
  }

  /** Has node `node` and the next asked whom they follow, if an append sent there at `since` waits LATE for `answer` where no node named a leader when it was sent, and none was asked lately; until it is answered, or a leader is named. */
  async learn(stream: string, node: number, since: number, answer: Promise<unknown>): Promise<void> {
    const n = this.#c.count;
    if (n < 2 || this.unasked()) return;
    let timer: ReturnType<typeof setTimeout> | undefined;
    const late = new Promise<boolean>((r) => (timer = setTimeout(r, Math.max(since + LATE - performance.now(), 0), true).unref()));
    const waits = await Promise.race([answer.then(() => false), late]);
    clearTimeout(timer);
    if (!waits || this.unasked()) return;
    this.#learns ??= new Promise<void>((over) => {
      const asks = [node, (node + 1) % n].map(async (i) => {
        await this.ask(i, stream);
        if (this.leads()) over();
      });
      void Promise.all(asks).then(() => over());
    }).finally(() => (this.#learns = undefined));
    await Promise.race([answer, this.#learns]);
  }

  /** The appends of `home` are late: it waits with the others at its node for what the asks say, until they are not. */
  wait(home: Home): void {
    let w = this.#asks.get(home.at);
    if (!w) {
      w = { homes: new Set(), asking: new Asking(home.at), again: 0, timer: undefined, due: false };
      this.#asks.set(home.at, w);
    }
    w.homes.add(home);
    this.#news(home.at, w);
  }

  #news(node: number, w: Waiting): void {
    if (w.due) return;
    w.due = true;
    setImmediate(() => this.#look(node, w));
  }

  /** Asks node `node` and another whom they follow, every LATE, and moves the homes that wait there by what they say; over once none waits. */
  #look(node: number, w: Waiting): void {
    w.due = false;
    clearTimeout(w.timer);
    const now = performance.now();
    for (const h of [...w.homes]) {
      const waits = h.at === node && (h.late() ?? Infinity) <= now && !this.unasked();
      const to = waits ? w.asking.to(now, h.since) : undefined;
      if (waits && to === undefined) continue;
      w.homes.delete(h);
      if (to !== undefined) {
        // (nodes that name each other: not to and fro as fast as they answer; the answer to what is
        // asked after such a wait comes a little later than LATE after the move before)
        if (now < Math.max(h.since, h.calm) + LATE) h.calm = now + LATE;
        h.go(to);
      }
      h.look(); // (at once: the new home may be silent too)
    }
    const [first] = w.homes;
    if (!first) {
      this.#asks.delete(node);
      return;
    }
    if (now >= w.again) {
      for (const i of [node, w.asking.ask(now, this.#c.count)]) {
        void this.ask(i, first.stream).then((a) => {
          if (!a || this.#asks.get(node) !== w) return;
          w.asking.said(i, now, performance.now(), a.said);
          this.#news(node, w);
        });
      }
      w.again = now + LATE;
    }
    const silent = w.asking.silentAt;
    const until = silent > now ? Math.min(silent, w.again) : w.again;
    w.timer = setTimeout(() => this.#news(node, w), until - now);
    w.timer.unref();
  }
}

/** What an answer to where a stream is says of a leader, if it does. */
export function followsOf(doc: JsonValue): JsonObject | undefined {
  const f = isObject(doc) ? doc.follows : undefined;
  return isObject(f) && asU64(f.term) !== undefined ? f : undefined;
}

/** An append its home waits for: its attempts, each at a home, or on its way by itself from node to node (Home.#alone). */
export class Out {
  readonly body: Uint8Array;
  /** its attempts: the newest decides when it goes on */
  readonly t: Tries;
  readonly since: number;
  /** its outcome: null if stored, else why not */
  readonly told: Promise<Leader0Error | null>;
  tell!: (out: Leader0Error | null) => void;
  done = false;
  /** its attempts sent and not ended */
  flying = 0;
  /** told once no attempt is out that may store it */
  refused: Leader0Error | undefined;
  /** how often it went on by itself */
  steps = 0;

  constructor(body: Uint8Array, t: Tries, since: number) {
    this.body = body;
    this.t = t;
    this.since = since;
    this.told = new Promise((r) => (this.tell = r));
  }
}

/** Where the appends of a producer go, and those whose outcome is waited for, in their order: walked only to send them all to another home. */
export class Home {
  readonly #c: Client;
  readonly stream: string;
  at = 0;
  /** which home this is, counted, and since when */
  count = 0;
  since = -Infinity;
  /** the nodes are not asked for it before this: it has just moved twice */
  calm = -Infinity;
  readonly out = new Set<Out>();
  /** when the home last stored one, and since when those another node took waited */
  readonly #stored = new Stores();
  /** it stored one of its own appends since it became the home (`listed`) */
  #own = false;
  /** the connection they go out on, once one did */
  #conn: Conn | undefined;
  /** how many homes in a row failed them, none answering one, and the last that `#next` chose */
  #failed = 0;
  #turn = 0;
  /** it is soon sent all that is waited for */
  #owes = false;
  #watched = false;

  constructor(c: Client, stream: string) {
    this.#c = c;
    this.stream = stream;
  }

  /** When the home last stored one, and since when those another node took waited. */
  get stores(): Stores {
    return this.#stored;
  }

  /** Node `at` is the home, with nothing to send there yet. */
  begin(at: number): void {
    this.at = this.#turn = at;
    this.count++;
    this.#stored.moved(); // (a home of its own, as `go` makes one: what another node took then is not its own)
    this.#own = false;
    this.#conn = undefined;
    this.#owes = false;
  }

  /**
   * Node `to` is the home from now on, and is sent all that is waited for: after `rest` ms, or once
   * what has come in is read, which may settle some of it.
   */
  go(to: number, rest = 0): void {
    this.at = to;
    const count = ++this.count;
    this.since = performance.now();
    this.#stored.moved();
    this.#own = false;
    this.#conn = undefined;
    this.#owes = true;
    const send = (): void => {
      if (count !== this.count) return; // (left meanwhile)
      this.#owes = false;
      for (const o of this.out) this.#attempt(o, to, count);
    };
    if (rest) later(rest, send);
    else setImmediate(send);
  }

  /** An append that waited since `since` was stored at `now`, by the home or by another node. */
  took(byHome: boolean, since: number, now: number): void {
    this.#stored.stored(byHome, since, now);
    this.#own ||= byHome;
  }

  /** The node the appends are to go to, now that an answer that names a leader lists `first` first: the home if it stored one of its own appends since it became the home, else `first` (R21, rule 6). A home that fails is left by the rules of failure all the same. */
  listed(first: number): number {
    return this.#own ? this.at : first;
  }

  /** The home failed its appends: the next node in turn is the home, whoever leads, after the last that this chose, not after the home. */
  next(): void {
    const n = this.#c.count;
    this.#turn = turn(this.#turn, this.at, n);
    this.go(this.#turn, ++this.#failed % n ? 0 : backoffMs(this.#failed / n));
  }

  /** An append to wait for since `since`, sent to the home behind those before it; or that was sent there already, for the answer `first`. */
  give(body: Uint8Array, t: Tries, since: number, first?: Promise<{ f?: Frame; err?: unknown }> | null): Out {
    const o = new Out(body, t, since);
    if (!this.out.size) this.#stored.begins(since);
    this.out.add(o);
    if (first) {
      const { at, count } = this;
      const k = ++t.attempt;
      o.flying++;
      void first.then(({ f, err }) => this.#ended(o, k, at, count, f, err));
    } else if (this.#conn?.lost && this.#c.following.leads()) this.next();
    else if (!this.#owes) this.#attempt(o, this.at, this.count);
    if (!this.#watched) {
      this.#watched = true;
      later(since + LATE - performance.now(), () => this.look());
    }
    return o;
  }

  /** Waits for none of its appends any more. */
  end(): void {
    for (const o of this.out) o.done = true;
    this.out.clear();
  }

  /** Sends `o` to `node`, the home counted `count` (0: it goes there by itself; `own`: the home it is then, counted, 0: none), once that is reached: unless a newer attempt began by then, or it needs none. */
  #attempt(o: Out, node: number, count: number, own = count): void {
    const k = ++o.t.attempt;
    let wanted = true;
    let sent = false;
    const sends = (c: Conn): boolean => {
      wanted = !o.done && !o.refused && k === o.t.attempt;
      if (wanted) {
        sent = true;
        o.flying++;
        if (count === this.count) this.#conn = c;
      }
      return wanted;
    };
    const ended = (f?: Frame, err?: unknown): void => {
      if (!wanted) return;
      if (!sent) o.flying++; // (`#ended` counts it out)
      this.#ended(o, k, node, count, f, err, own);
    };
    this.#c.call(node, K.Append, o.body, sends).then(ended, (e: unknown) => ended(undefined, e));
  }

  /** Attempt `k` of `o` ended: the home is left if it closed the connection, refused the dial, or said nothing in all that time; else an append whose newest attempt ends without an outcome goes on at once, whatever older ones wait for. */
  #ended(o: Out, k: number, node: number, count: number, f: Frame | undefined, err: unknown, own = count): void {
    o.flying--;
    // (the home's own: sent to the node that was the home then, and is still)
    const byHome = own !== 0 && own === this.count;
    // (an older node was sent nothing: it is one that refuses the dial)
    if (err instanceof OldProtocolError) err = new NotSentError(err.message, { cause: err });
    if (f?.kind === K.Ack) this.#failed = 0;
    const gone = err instanceof TransportError && !(err instanceof TimeoutError && err.heard);
    const left = gone && count === this.count && this.#c.following.leads();
    if (!o.done) {
      const out = settle(o.t, f, err);
      if (out) o.refused = out; // (no attempt begins)
      if (out === null) this.#tell(o, null, byHome);
      else if (o.refused) {
        if (!o.flying) this.#tell(o, o.refused);
      } else if (k === o.t.attempt && !left) void this.#alone(o, k, node);
    } else if (byHome && settle(o.t, f, err) === null) {
      const now = performance.now(); // (another node's ack told it first)
      this.took(true, now, now);
    }
    if (left) this.next();
  }

  /** `o` goes on by itself to the node after `node`, where attempt `k` ended, the same bytes; each round of the nodes is waited after. */
  async #alone(o: Out, k: number, node: number): Promise<void> {
    const n = this.#c.count;
    if (++o.steps % n === 0) await new Promise<void>((r) => later(backoffMs(o.steps / n), r));
    // (told, or its home has it sent)
    const to = (node + 1) % n;
    if (!o.done && !o.refused && k === o.t.attempt && !this.#owes) this.#attempt(o, to, 0, to === this.at ? this.count : 0);
  }

  #tell(o: Out, out: Leader0Error | null, byHome = false): void {
    this.out.delete(o);
    o.done = true;
    if (!out) this.took(byHome, o.since, performance.now());
    else if (o.t.unknown && !(out instanceof OutcomeUnknownError)) {
      out = new OutcomeUnknownError(`${out.message}, after an attempt whose outcome was unknown`, { cause: out, refused: out instanceof RefusedError ? out.reason : undefined });
    }
    o.tell(out);
  }

  /** When its appends have waited LATE, none stored in that time, and it may be asked for (undefined: none waits). */
  late(): number | undefined {
    const [first] = this.out;
    const since = this.#stored.since(first?.since);
    return since === undefined ? undefined : Math.max(since + LATE, this.calm);
  }

  /** Has the nodes asked whom they follow once its appends are late. */
  look(): void {
    const late = this.late();
    const f = this.#c.following;
    if (late === undefined || this.#c.count < 2) {
      this.#watched = false; // (the next append has it look again)
      return;
    }
    const wait = f.unasked() ? LATE : late - performance.now();
    if (wait > 0) later(wait, () => this.look());
    else f.wait(this);
  }
}
