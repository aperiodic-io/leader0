// Real leader0-node processes on loopback for the acceptance scenarios, as the C client's
// test_acceptance.c and the Go SDK's integration tests run them: `leader0-node init`, each node's
// config with the overrides the scenarios need, `serve`, killed, stopped and restarted.
//
// The node binary: $LEADER0_NODE (CI sets it, and a run without one there fails), else
// ../../target/release/leader0-node from this package, else the scenarios are skipped.
import { type ChildProcess, execFileSync, spawn } from "node:child_process";
import { accessSync, constants, mkdtempSync, openSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import * as net from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";

import { Client, type ClientOptions } from "../src/index.ts";

export function nodeBin(): string | undefined {
  const env = process.env.LEADER0_NODE;
  if (env) {
    accessSync(env, constants.X_OK); // (named and not there: fail, not skip)
    return resolve(env);
  }
  const local = resolve(import.meta.dirname, "../../../target/release/leader0-node");
  try {
    accessSync(local, constants.X_OK);
    return local;
  } catch {
    return undefined;
  }
}

function portFree(port: number): Promise<boolean> {
  return new Promise((ok) => {
    const s = net.createServer();
    s.once("error", () => ok(false));
    s.listen(port, "127.0.0.1", () => s.close(() => ok(true)));
  });
}

/** n free ports in a row, below the kernel's ephemeral range, clear of the C tests' (10200..12000). */
async function freeBase(n: number): Promise<number> {
  for (let k = 0; k < 200; k++) {
    const base = 20000 + 3 * Math.floor(Math.random() * 3500);
    let ok = true;
    for (let i = 0; i < n && ok; i++) ok = await portFree(base + i);
    if (ok) return base;
  }
  throw new Error("no free ports");
}

const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

function listening(addr: string): Promise<boolean> {
  const port = Number(addr.slice(addr.lastIndexOf(":") + 1));
  return new Promise((ok) => {
    const s = net.connect({ host: "127.0.0.1", port });
    s.once("connect", () => {
      s.destroy();
      ok(true);
    });
    s.once("error", () => ok(false));
  });
}

/** Whether thread `tid` of `pid` is not stopped (one that is gone is not running). */
function running(pid: number, tid: string): boolean {
  try {
    const s = readFileSync(`/proc/${pid}/task/${tid}/stat`, "utf8");
    return s[s.lastIndexOf(")") + 2] !== "T";
  } catch {
    return false;
  }
}

/** SIGSTOP, resolved once every thread of the process is stopped, where there is a /proc: the
 * signal is taken when a thread next runs, so one could still answer a request sent right
 * after `kill`, even with the main thread stopped already. */
export async function freeze(p: ChildProcess): Promise<void> {
  if (!p.pid) return;
  if (!p.kill("SIGSTOP")) throw new Error(`process ${p.pid} is gone`);
  let tids: string[] = [];
  try {
    tids = readdirSync(`/proc/${p.pid}/task`);
  } catch {
    return; // (no /proc: not Linux)
  }
  for (let n = 0; tids.some((t) => running(p.pid!, t)); n++) {
    if (n === 5000) throw new Error(`process ${p.pid} did not stop`);
    await sleep(2);
  }
}

export class Cluster {
  readonly bin: string;
  readonly dir: string;
  addrs: string[] = [];
  token = "";
  tls = false;
  readonly procs: (ChildProcess | null)[] = [];

  private constructor(bin: string) {
    this.bin = bin;
    this.dir = mkdtempSync(join(tmpdir(), "leader0-ts-"));
  }

  /** A cluster of n nodes, not started; null if the binary runs one node only (the Community node). */
  static async init(bin: string, n: number): Promise<Cluster | null> {
    const c = new Cluster(bin);
    const args = ["init", "--nodes", String(n), "--dir", c.dir, "--base-port", String(await freeBase(n)), "--segment-mb", "1"];
    try {
      execFileSync(bin, args, { stdio: "pipe" });
    } catch (e) {
      const out = String((e as { stderr?: Buffer }).stderr ?? "") + String((e as { stdout?: Buffer }).stdout ?? "");
      rmSync(c.dir, { recursive: true, force: true });
      if (n > 1 && /this binary runs one node/.test(out)) return null;
      throw new Error(`leader0-node init failed: ${out}`);
    }
    const cl = JSON.parse(readFileSync(join(c.dir, "cluster.json"), "utf8")) as { token: string; nodes: string[] };
    c.token = cl.token;
    c.addrs = cl.nodes;
    c.procs.push(...cl.nodes.map(() => null));
    return c;
  }

  get n(): number {
    return this.addrs.length;
  }

  /** The addresses a client dials: tls:// ones for a cluster over TLS. */
  get dialAddrs(): string[] {
    return this.addrs.map((a) => (this.tls ? a.replace("tcp://", "tls://") : a));
  }

  /** Starts node i (its config with the overrides the scenarios need) and waits till it listens. */
  async start(i: number): Promise<void> {
    const path = join(this.dir, `node-${i}.json`);
    const cfg = JSON.parse(readFileSync(path, "utf8")) as Record<string, unknown>;
    cfg.streams = { state: { compacted: true } };
    cfg.dedup_window_ms = 300000;
    // (every SDK's test cluster: a claim waits this long for its peers' promises, and at
    // 300 ms a busy runner failed claims)
    cfg.rpc_timeout_ms = 1000;
    if (this.tls) {
      cfg.tls = { cert: join(this.dir, "node.pem"), key: join(this.dir, "node.key"), ca: join(this.dir, "ca.pem") };
      // (its peers at their tls:// addresses)
      for (const p of cfg.peers as { addr: string }[]) p.addr = p.addr.replace("tcp://", "tls://");
    }
    writeFileSync(path, JSON.stringify(cfg));
    const log = openSync(join(this.dir, `n${i}.log`), "a");
    const p = spawn(this.bin, ["serve", "--config", path, "--threads", "2"], {
      stdio: ["ignore", log, log],
      env: { ...process.env, RUST_LOG: "warn" },
    });
    this.procs[i] = p;
    let exited = false;
    p.once("exit", () => {
      exited = true;
    });
    while (!(await listening(this.addrs[i]))) {
      if (exited) throw new Error(`node ${i} exited before it listened: ${readFileSync(join(this.dir, `n${i}.log`), "utf8")}`);
      await sleep(20);
    }
  }

  async startAll(): Promise<void> {
    for (let i = 0; i < this.n; i++) await this.start(i);
  }

  /** Kills node i (SIGKILL): what it had in flight is not answered. */
  async kill(i: number): Promise<void> {
    const p = this.procs[i];
    if (!p) return;
    this.procs[i] = null;
    if (p.exitCode === null && p.signalCode === null) {
      const gone = new Promise((r) => p.once("exit", r));
      p.kill("SIGKILL");
      await gone;
    }
  }

  /** Stops node i (SIGSTOP): it takes connections and requests, and answers none, till cont. */
  async stop(i: number): Promise<void> {
    const p = this.procs[i];
    if (p) await freeze(p);
  }

  cont(i: number): void {
    this.procs[i]?.kill("SIGCONT");
  }

  client(options: ClientOptions = {}, token = this.token, addrs = this.dialAddrs): Client {
    const ca = this.tls ? readFileSync(join(this.dir, "ca.pem")) : undefined;
    return Client.connect(addrs, token, { ca, ...options });
  }

  /** Makes a CA and a node certificate for 127.0.0.1: false if there is no openssl. */
  makeCerts(): boolean {
    const sh = [
      "openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -keyout ca.key -out ca.pem -days 1 -subj /CN=test-ca",
      "openssl req -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -keyout node.key -out node.csr -subj /CN=node",
      "printf 'subjectAltName=IP:127.0.0.1\\nextendedKeyUsage=serverAuth,clientAuth\\n' > ext",
      "openssl x509 -req -in node.csr -CA ca.pem -CAkey ca.key -CAcreateserial -out node.pem -days 1 -extfile ext",
    ].join(" && ");
    try {
      execFileSync("sh", ["-c", sh], { cwd: this.dir, stdio: "ignore" });
      return true;
    } catch {
      return false;
    }
  }

  async destroy(): Promise<void> {
    for (let i = 0; i < this.n; i++) {
      this.cont(i);
      await this.kill(i);
    }
    rmSync(this.dir, { recursive: true, force: true });
  }
}
