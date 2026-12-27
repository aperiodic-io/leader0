// One multiplexed connection to a node: many requests in flight, answers matched by req_id, and
// live feeds (a tail, a follow) whose frames come on their request's id. Node's net and tls, no
// native addon. A connection holds the process open only while something waits on it.

import * as net from "node:net";
import * as tls from "node:tls";

import { concat } from "./bytes.ts";
import { TransportError, InvalidArgumentError, NotSentError, OldProtocolError, RemoteError, TimeoutError } from "./errors.ts";
import { K, OLDEST_PEER_PROTOCOL, PEER_PROTOCOL, ctlHello, frameHeader } from "./wire.ts";

export interface Frame {
  kind: number;
  body: Uint8Array;
}

/** A node's address: tcp://host:port or tls://host:port ([v6]:port too). */
export interface Addr {
  text: string;
  tls: boolean;
  host: string;
  port: number;
}

export function parseAddr(a: string): Addr {
  const m = /^(tcp|tls):\/\/(\[[^\]]+\]|[^:/[\]]+):([0-9]{1,5})$/.exec(a);
  const port = m ? Number(m[3]) : 0;
  if (!m || port < 1 || port > 65535) {
    throw new InvalidArgumentError(`leader0: bad address (want tcp://host:port or tls://host:port): ${a}`);
  }
  const host = m[2].startsWith("[") ? m[2].slice(1, -1) : m[2];
  return { text: a, tls: m[1] === "tls", host, port };
}

export interface DialOptions {
  token: string;
  timeoutMs: number;
  /** tls:// nodes: the CAs (PEM) their certificates are checked against (none: the system's) */
  ca?: string | Uint8Array | (string | Uint8Array)[];
  /** tls:// nodes: the name their certificate is checked for (none: the address's host) */
  serverName?: string;
  /** tls:// nodes: anything else for tls.connect (a client certificate, ...) */
  tls?: tls.ConnectionOptions;
}

interface Pending {
  resolve: (f: Frame) => void;
  reject: (e: Error) => void;
  timer: ReturnType<typeof setTimeout> | undefined;
}

interface Feed {
  frame: (f: Frame) => void;
  end: (e: Error) => void;
}

function openSocket(addr: Addr, o: DialOptions): Promise<net.Socket> {
  return new Promise((resolve, reject) => {
    let sock: net.Socket;
    const what = addr.tls ? `TLS to ${addr.text}` : `cannot connect to ${addr.text}`;
    try {
      if (addr.tls) {
        const name = o.serverName ?? addr.host;
        sock = tls.connect({
          ...o.tls,
          host: addr.host,
          port: addr.port,
          ca: (o.ca as tls.ConnectionOptions["ca"]) ?? o.tls?.ca,
          servername: net.isIP(name) ? undefined : name,
          checkServerIdentity: (_host, cert) => tls.checkServerIdentity(name, cert),
          rejectUnauthorized: true,
          minVersion: "TLSv1.2",
        });
      } else {
        sock = net.connect({ host: addr.host, port: addr.port });
      }
    } catch (e) {
      reject(new TransportError(`leader0: ${what}: ${(e as Error).message}`, { cause: e }));
      return;
    }
    const timer = setTimeout(() => {
      sock.destroy();
      reject(new TimeoutError(`leader0: ${what}: no answer in time`));
    }, o.timeoutMs);
    const fail = (e: Error): void => {
      clearTimeout(timer);
      sock.destroy();
      reject(new TransportError(`leader0: ${what}: ${e.message}`, { cause: e }));
    };
    sock.once("error", fail);
    sock.once(addr.tls ? "secureConnect" : "connect", () => {
      clearTimeout(timer);
      sock.off("error", fail);
      resolve(sock);
    });
  });
}

export class Conn {
  readonly addr: string;
  readonly #sock: net.Socket;
  readonly #pending = new Map<number, Pending>();
  readonly #feeds = new Map<number, Feed>();
  #nextId = 1;
  #err: Error | null = null;
  #chunks: Uint8Array[] = [];
  #have = 0;
  #holds = 0;
  /** how often bytes of the node's came in */
  #reads = 0;
  /** let go of (`leave`) */
  #left = false;

  constructor(sock: net.Socket, addr: string) {
    this.#sock = sock;
    this.addr = addr;
    sock.setNoDelay(true);
    sock.on("data", (c: Uint8Array) => this.#data(c));
    sock.on("error", (e) => this.close(e));
    sock.on("close", () => this.close(new Error("closed by the node")));
    this.#ref();
  }

  /**
   * Opens addr and says hello: the node answers an accepted hello with an Ack of its peer
   * protocol, and closes the connection otherwise (a token it does not take).
   */
  static async dial(addr: Addr, o: DialOptions): Promise<Conn> {
    const start = Date.now();
    const c = new Conn(await openSocket(addr, o), addr.text);
    let f: Frame;
    try {
      f = await c.request(K.Hello, ctlHello(o.token), Math.max(1, o.timeoutMs - (Date.now() - start)));
    } catch (e) {
      c.close(e as Error);
      if (e instanceof TimeoutError) throw new TimeoutError(`leader0: hello to ${addr.text}: no answer in time`);
      throw new TransportError(
        `leader0: hello to ${addr.text}: connection closed (a token the node does not take closes the connection)`,
        { cause: e },
      );
    }
    if (f.kind === K.Error) {
      c.close(new Error("hello refused"));
      throw new RemoteError(`leader0: hello to ${addr.text} refused: ${new TextDecoder().decode(f.body)}`);
    }
    const proto = f.kind === K.Ack && f.body.length >= 4 ? new DataView(f.body.buffer, f.body.byteOffset).getUint32(0, true) : 0;
    if (proto < OLDEST_PEER_PROTOCOL) {
      c.close(new Error("an older node"));
      throw new OldProtocolError(
        `leader0: an older node: ${addr.text}: a node of peer protocol ${proto} (0: its hello answer says none): this client speaks ${PEER_PROTOCOL}`,
      );
    }
    return c;
  }

  get closed(): boolean {
    return this.#err !== null;
  }

  /** Sends a request and waits for its answer, up to timeoutMs (<= 0: for ever). */
  request(kind: number, body: Uint8Array, timeoutMs: number): Promise<Frame> {
    if (this.#err) return Promise.reject(new NotSentError(this.#closedError().message, { cause: this.#err }));
    const id = this.#nextId++;
    const reads = this.#reads;
    return new Promise<Frame>((resolve, reject) => {
      const p: Pending = { resolve, reject, timer: undefined };
      if (timeoutMs > 0) {
        const over = (): void => {
          if (!this.#pending.delete(id)) return;
          const e = new TimeoutError(`leader0: ${this.addr}: no answer in time`);
          e.heard = this.#reads !== reads;
          reject(e);
          this.#ref();
        };
        // (what is in the socket already is read first: this thread may have been busy; twice, as
        // Bun runs an immediate that a timer set before it reads)
        p.timer = setTimeout(() => setImmediate(() => setImmediate(over)), timeoutMs);
      }
      this.#pending.set(id, p);
      this.#ref();
      this.#write(kind, id, body);
    });
  }

  /** Opens a feed: its first frame (body) now, every frame on its id to `frame`, its end to `end`. */
  feed(kind: number, body: Uint8Array, frame: (f: Frame) => void, end: (e: Error) => void): number {
    if (this.#err) throw this.#closedError();
    const id = this.#nextId++;
    this.#feeds.set(id, { frame, end });
    this.#write(kind, id, body);
    return id;
  }

  /** Sends one more frame on a feed's id (a change of its set). */
  send(kind: number, id: number, body: Uint8Array): void {
    if (this.#err) throw this.#closedError();
    this.#write(kind, id, body);
  }

  /** Something waits on the connection (a feed's reader): it holds the process open meanwhile. */
  hold(n: 1 | -1): void {
    this.#holds += n;
    this.#ref();
  }

  /** Takes no request more, and closes once none waits on it. */
  leave(): void {
    this.#left = true;
    this.#ref();
  }

  /** Whether it ended otherwise than by being let go of. */
  get lost(): boolean {
    return this.closed && !this.#left;
  }

  /** Closes the connection, once: every request unanswered fails, every feed ends. */
  close(err: Error = new Error("closed")): void {
    if (this.#err) return;
    this.#err = err;
    this.#sock.destroy();
    const pending = [...this.#pending.values()];
    const feeds = [...this.#feeds.values()];
    this.#pending.clear();
    this.#feeds.clear();
    const e = this.#closedError();
    for (const p of pending) {
      clearTimeout(p.timer);
      p.reject(e);
    }
    for (const f of feeds) f.end(e);
  }

  #closedError(): TransportError {
    return new TransportError(`leader0: ${this.addr}: connection closed: ${this.#err?.message}`, { cause: this.#err });
  }

  #ref(): void {
    if (this.#err) return;
    if (this.#left && this.#pending.size === 0) this.close(new Error("let go of"));
    else if (this.#pending.size > 0 || this.#holds > 0) this.#sock.ref();
    else this.#sock.unref();
  }

  #write(kind: number, id: number, body: Uint8Array): void {
    const h = new Uint8Array(13);
    const v = new DataView(h.buffer);
    v.setUint32(0, 9 + body.length, true);
    h[4] = kind;
    v.setBigUint64(5, BigInt(id), true);
    this.#sock.cork();
    this.#sock.write(h);
    if (body.length) this.#sock.write(body);
    this.#sock.uncork();
  }

  #data(chunk: Uint8Array): void {
    this.#reads++;
    this.#chunks.push(chunk);
    this.#have += chunk.length;
    while (this.#have >= 13) {
      let head: { kind: number; id: number; bodyLen: number };
      try {
        head = frameHeader(this.#peek(13));
      } catch (e) {
        this.close(e as Error);
        return;
      }
      if (this.#have < 13 + head.bodyLen) return;
      const body = this.#take(13 + head.bodyLen).subarray(13);
      this.#deliver(head.kind, head.id, body);
      if (this.#err) return;
    }
  }

  #peek(n: number): Uint8Array {
    if (this.#chunks[0].length < n) this.#chunks = [concat(this.#chunks)];
    return this.#chunks[0].subarray(0, n);
  }

  #take(n: number): Uint8Array {
    this.#have -= n;
    const first = this.#chunks[0];
    if (first.length >= n) {
      if (first.length === n) this.#chunks.shift();
      else this.#chunks[0] = first.subarray(n);
      return first.subarray(0, n);
    }
    const out = new Uint8Array(n);
    let at = 0;
    while (at < n) {
      const c = this.#chunks[0];
      const k = Math.min(c.length, n - at);
      out.set(c.subarray(0, k), at);
      at += k;
      if (k === c.length) this.#chunks.shift();
      else this.#chunks[0] = c.subarray(k);
    }
    return out;
  }

  #deliver(kind: number, id: number, body: Uint8Array): void {
    const p = this.#pending.get(id);
    if (p) {
      this.#pending.delete(id);
      clearTimeout(p.timer);
      this.#ref();
      p.resolve({ kind, body });
      return;
    }
    // (else a feed's, or an answer to a request given up on)
    this.#feeds.get(id)?.frame({ kind, body });
  }
}
