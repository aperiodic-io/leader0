// A node and the HTTP gateway in front of it, as real processes, for the tests that need the
// real gateway. These are live tests: they run when `LEADER0_BIN_DIR` names a directory that
// holds `leader0-node-single-agents` (the one-node binary with the agents' addon, whose forks the
// tests read) and `leader0-gateway-community`, and are skipped without it: CI's clients job builds
// both. Each takes `live` as its options.
import { spawn, execFileSync } from 'node:child_process';
import { mkdtempSync, readFileSync, writeFileSync, rmSync, existsSync, openSync } from 'node:fs';
import { createServer, connect } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const bins = process.env.LEADER0_BIN_DIR;
export const live = { skip: !bins && 'live: needs a gateway (LEADER0_BIN_DIR)' };
const bin = (name) => {
  const p = join(bins, name);
  if (!existsSync(p)) throw new Error(`${p} is not there (LEADER0_BIN_DIR)`);
  return p;
};
/** Ports in a block of each process's own (by its pid), below those the system hands out: the tests
 *  of several files run at once, and one that asked the system for a free port, closed it and went to
 *  start its node could be given the same by another's ask, so that its gateway spoke to the other's node
 *  and was refused its token (502, "waits for a node that says its dedup window"). */
export const PORT_BLOCK = 100;
const BLOCKS = 120;
export const portBlock = (pid) => {
  const from = 20000 + (pid % BLOCKS) * PORT_BLOCK;
  return [from, from + PORT_BLOCK];
};
let taken = 0;
const free = (p) =>
  new Promise((ok) => {
    const s = createServer().on('error', () => ok(false)).listen(p, '127.0.0.1', () => s.close(() => ok(true)));
  });
const port = async () => {
  const [from] = portBlock(process.pid);
  for (;;) {
    const p = from + (taken++ % PORT_BLOCK);
    if (await free(p)) return p;
  }
};
const listening = async (p, child) => {
  for (const deadline = Date.now() + 30_000; ; ) {
    const up = await new Promise((ok) => connect(p, '127.0.0.1').on('connect', function () { this.destroy(); ok(true); }).on('error', () => ok(false)));
    if (up) return;
    if (Date.now() > deadline || child.exitCode !== null) throw new Error(`nothing listens on ${p}`);
    await new Promise((ok) => setTimeout(ok, 50));
  }
};

/** Starts both, for the test `t` (stopped after it): the door's URL, a key to `acme/` (`key-bolt`: to `bolt/`), and
 *  `restartGateway()` (killed and started again on its port: it holds no owner after). */
export async function community(t) {
  const dir = mkdtempSync(join(tmpdir(), 'leader0-ts-'));
  const [nodePort, httpPort] = [await port(), await port()];
  execFileSync(bin('leader0-node-single-agents'), ['init', '--nodes', '1', '--segment-mb', '1', '--base-port', String(nodePort), '--dir', dir]);
  const { token } = JSON.parse(readFileSync(join(dir, 'cluster.json')));
  writeFileSync(join(dir, 'gateway.json'), JSON.stringify({
    listen_http: `127.0.0.1:${httpPort}`, nodes: [`tcp://127.0.0.1:${nodePort}`], node_token: token,
    tokens: [{ token: 'key-acme', prefixes: ['acme/'] }, { token: 'key-bolt', prefixes: ['bolt/'] }],
  }));
  const run = (name, args) => spawn(bin(name), args, { stdio: ['ignore', 'ignore', openSync(join(dir, `${name}.log`), 'a')] });
  const node = run('leader0-node-single-agents', ['serve', '--config', join(dir, 'node-0.json')]);
  let gateway = run('leader0-gateway-community', ['--config', join(dir, 'gateway.json')]);
  const restartGateway = async () => {
    gateway.kill('SIGKILL');
    await new Promise((ok) => gateway.once('exit', ok));
    gateway = run('leader0-gateway-community', ['--config', join(dir, 'gateway.json')]);
    await listening(httpPort, gateway);
  };
  t.after(() => {
    node.kill('SIGKILL');
    gateway.kill('SIGKILL');
    rmSync(dir, { recursive: true, force: true });
  });
  await listening(nodePort, node);
  await listening(httpPort, gateway);
  return { url: `http://127.0.0.1:${httpPort}`, key: 'key-acme', restartGateway };
}
