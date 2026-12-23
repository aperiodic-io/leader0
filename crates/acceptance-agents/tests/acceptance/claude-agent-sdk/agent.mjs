// The Claude Agent SDK on a Leader0SessionStore, from a shell, with the operations of
// clients/python/tests/gateway/drive.py's claude, claude-sessions and claude-conformance:
//   LEADER0_URL=... LEADER0_KEY=... node agent.mjs claude <prefix> new|continue   (a turn a line of
//   stdin, `{"reply"}` out; its Claude Code is claude_code.py: no network, no model)
//   ... node agent.mjs claude-sessions <prefix> | claude-conformance <prefix>
import { createInterface } from 'node:readline';
import { fileURLToPath } from 'node:url';
import { getSessionMessages, listSessions, query } from '@anthropic-ai/claude-agent-sdk';
import { runSessionStoreConformance } from '@anthropic-ai/claude-agent-sdk/testing';
import { Leader0SessionStore } from '../../../../../clients/typescript/gateway/claude-agent-sdk.js';
import { Leader0 } from '../../../../../clients/typescript/gateway/index.js';

const [op, prefix, which] = process.argv.slice(2);
const leader0 = new Leader0({ url: process.env.LEADER0_URL, key: process.env.LEADER0_KEY });
const sessionStore = new Leader0SessionStore(leader0, { prefix });
const say = (v) => console.log(JSON.stringify(v));

if (op === 'claude') {
  async function* turns() {
    say({ session: prefix });
    for await (const turn of createInterface({ input: process.stdin })) {
      yield { type: 'user', message: { role: 'user', content: turn }, parent_tool_use_id: null };
    }
  }
  const claudeCode = new URL('../../../../../clients/python/tests/gateway/claude_code.py', import.meta.url);
  const options = { sessionStore, continue: which === 'continue', pathToClaudeCodeExecutable: fileURLToPath(claudeCode) };
  let reply;
  for await (const m of query({ prompt: turns(), options })) {
    if (m.type === 'assistant') reply = m.message.content[0].text;
    // (at the result: the turn's transcript is in the store by now)
    if (m.type === 'result') say({ reply });
  }
} else if (op === 'claude-sessions') {
  const dir = process.cwd();
  for (const { sessionId } of await listSessions({ dir, sessionStore })) {
    const said = await getSessionMessages(sessionId, { dir, sessionStore });
    say(said.filter((m) => m.type === 'user').map((m) => m.message.content));
  }
} else if (op === 'claude-conformance') {
  let [n, tests] = [0, []];
  runSessionStoreConformance(() => new Leader0SessionStore(leader0, { prefix: `${prefix}/${n++}` }), {
    test: (name, run) => tests.push([name, run]),
  });
  for (const [name, run] of tests) {
    await run().catch((e) => {
      throw new Error(name, { cause: e });
    });
  }
  console.log(`${tests.length} tests`);
} else throw new Error(`not an operation: ${op}`);
