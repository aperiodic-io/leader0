// A LangGraph graph on an exclusive Leader0Saver, from a shell, as the operation `langgraph` of
// clients/python/tests/gateway/drive.py is:
//   LEADER0_URL=... LEADER0_KEY=... node agent.mjs <thread>   (its one node a model that answers
//   with how many messages the thread holds: a turn a line of stdin, `{"turn", "reply"}` out)
import { existsSync } from 'node:fs';
import { createInterface } from 'node:readline';
import { setTimeout as sleep } from 'node:timers/promises';
import { Leader0 } from '@aperiodic-io/leader0-client/gateway';
import { Leader0Saver } from '@aperiodic-io/leader0-client/langgraph';
import { Annotation, Command, START, StateGraph, interrupt } from '@langchain/langgraph';

const [thread_id] = process.argv.slice(2);
const leader0 = new Leader0({ url: process.env.LEADER0_URL, key: process.env.LEADER0_KEY });
const say = (v) => console.log(JSON.stringify(v));
const Thread = Annotation.Root({ said: Annotation({ reducer: (a, b) => a.concat(b), default: () => [] }) });

async function model({ said }) {
  const heard = said.at(-1);
  if (heard.startsWith('ask ')) return { said: [`${heard.slice(4)}: ${interrupt(heard.slice(4))}`] };
  if (heard.startsWith('hold')) {
    say({ asked: heard });
    while (!existsSync(process.env.LEADER0_HOLD)) await sleep(50);
  }
  return { said: [`heard ${said.length}: ${heard}`] };
}

const graph = new StateGraph(Thread).addNode('model', model).addEdge(START, 'model').compile({ checkpointer: new Leader0Saver(leader0, { exclusive: true }) });
say({ session: thread_id });
for await (const turn of createInterface({ input: process.stdin })) {
  const what = turn.startsWith('resume ') ? new Command({ resume: turn.slice(7) }) : { said: [turn] };
  try {
    const got = await graph.invoke(what, { configurable: { thread_id }, durability: 'sync' });
    const [waits] = got.__interrupt__ ?? [];
    say({ turn, reply: waits ? `waits: ${waits.value}` : got.said.at(-1) });
  } catch (e) {
    say({ turn, error: `${e.name} ${e.status}` });
    process.exit(3);
  }
}
