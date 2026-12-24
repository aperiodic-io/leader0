// Fake nodes in the test's process: a TCP server that speaks the frame layer and answers each
// request as a test says (or not at all), so every ack status, error, silence and closed
// connection the client must handle can be made to happen.
import * as net from "node:net";

import { encodeFrame, frameHeader, K, PEER_PROTOCOL } from "../src/wire.ts";

export interface Req {
  kind: number;
  id: number;
  body: Uint8Array;
  /** the body as text (a control request's JSON) */
  text: string;
  /** the control request's JSON, parsed by JSON.parse (when it is JSON) */
  json: Record<string, unknown> | undefined;
  sock: net.Socket;
  node: FakeNode;
}

/** What a handler does with a request: answer it (kind, body), or nothing (undefined: silence). */
export type Handler = (r: Req) => { kind: number; body: Uint8Array | string } | undefined | void;

const dec = new TextDecoder();
const enc = new TextEncoder();

export function reply(sock: net.Socket, kind: number, id: number, body: Uint8Array | string): void {
  if (!sock.destroyed) sock.write(encodeFrame(kind, id, typeof body === "string" ? enc.encode(body) : body));
}

/** An ack as a node of peer protocol 12 sends it: held by nodes 1 and 40. */
export const ack = (status: number, copies = 2): Uint8Array => Uint8Array.of(0x80 | status, copies, 0, 0, 0, 0, 2, 0, 1, 0, 0, 0, 40, 0, 0, 0);
/** An ack as a node before peer protocol 12 sends it: held by nodes 0 and 1. */
export const oldAck = (status: number, copies = 2): Uint8Array => Uint8Array.of(status, copies, 3, 0, 0, 0, 0, 0, 0, 0);

export class FakeNode {
  readonly server: net.Server;
  readonly socks = new Set<net.Socket>();
  readonly seen: Req[] = [];
  addr = "";
  port = 0;
  /** the protocol its hello answer says (0: an empty ack, as before AppendMany) */
  proto = PEER_PROTOCOL;
  /** the token it takes (any other closes the connection, as a node does) */
  token: string | undefined;
  handler: Handler;

  constructor(handler: Handler = () => undefined) {
    this.handler = handler;
    this.server = net.createServer((s) => this.#serve(s));
  }

  static async start(handler?: Handler, port = 0): Promise<FakeNode> {
    const n = new FakeNode(handler);
    await new Promise<void>((resolve) => n.server.listen(port, "127.0.0.1", resolve));
    n.port = (n.server.address() as net.AddressInfo).port;
    n.addr = `tcp://127.0.0.1:${n.port}`;
    return n;
  }

  /** Requests of a kind it was sent (hellos left out unless asked). */
  of(kind: number): Req[] {
    return this.seen.filter((r) => r.kind === kind);
  }

  /** Control requests of an op. */
  ops(op: string): Req[] {
    return this.seen.filter((r) => r.kind === K.Control && r.json?.op === op);
  }

  /** Closes every connection it holds (as a node killed: what was in flight is not answered). */
  drop(): void {
    for (const s of this.socks) s.destroy();
  }

  async stop(): Promise<void> {
    this.drop();
    await new Promise<void>((resolve) => this.server.close(() => resolve()));
  }

  #serve(s: net.Socket): void {
    this.socks.add(s);
    s.setNoDelay(true);
    s.on("close", () => this.socks.delete(s));
    s.on("error", () => {});
    let buf = new Uint8Array();
    s.on("data", (chunk: Uint8Array) => {
      const b = new Uint8Array(buf.length + chunk.length);
      b.set(buf);
      b.set(chunk, buf.length);
      buf = b;
      while (buf.length >= 13) {
        const h = frameHeader(buf);
        if (buf.length < 13 + h.bodyLen) break;
        const body = buf.slice(13, 13 + h.bodyLen);
        buf = buf.slice(13 + h.bodyLen);
        this.#request(s, h.kind, h.id, body);
      }
    });
  }

  #request(s: net.Socket, kind: number, id: number, body: Uint8Array): void {
    const text = dec.decode(body);
    let json: Record<string, unknown> | undefined;
    try {
      json = JSON.parse(text) as Record<string, unknown>;
    } catch {
      json = undefined;
    }
    const r: Req = { kind, id, body, text, json, sock: s, node: this };
    if (kind === K.Hello) {
      if (this.token !== undefined && json?.token !== this.token) {
        s.destroy();
        return;
      }
      const a = new Uint8Array(this.proto ? 4 : 0);
      if (this.proto) new DataView(a.buffer).setUint32(0, this.proto, true);
      reply(s, K.Ack, id, a);
      return;
    }
    this.seen.push(r);
    const out = this.handler(r);
    if (out) reply(s, out.kind, id, out.body);
  }
}

/** n fake nodes, each with the handler. */
export async function fakes(n: number, handler?: Handler): Promise<FakeNode[]> {
  return Promise.all(Array.from({ length: n }, () => FakeNode.start(handler)));
}

let dead = 0;

/**
 * A port nothing listens on: a low one, which the system never gives a listener that asks for any.
 * One listened on and closed was given to another test file's fake node, which answered.
 */
export async function deadPort(): Promise<string> {
  return `tcp://127.0.0.1:${++dead}`;
}

export const json = (v: unknown): { kind: number; body: string } => ({
  kind: K.ControlResp,
  body: JSON.stringify(v, (_k, x) => (typeof x === "bigint" ? `@@${x}@@` : x)).replace(/"@@(\d+)@@"/g, "$1"),
});

/** A Batches body of the batches. */
export function batches(...bs: Uint8Array[]): Uint8Array {
  const out = new Uint8Array(bs.reduce((n, b) => n + 4 + b.length, 0));
  const v = new DataView(out.buffer);
  let at = 0;
  for (const b of bs) {
    v.setUint32(at, b.length, true);
    out.set(b, at + 4);
    at += 4 + b.length;
  }
  return out;
}
