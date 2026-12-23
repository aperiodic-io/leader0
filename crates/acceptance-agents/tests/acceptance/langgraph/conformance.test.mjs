// LangGraph's conformance suite of a checkpointer, each of its savers a prefix of its own:
//   LEADER0_URL=... LEADER0_KEY=... npx vitest run --globals conformance.test.mjs
// (the suite's own command, validate-checkpointer, does not start in 1.2.1)
import { Leader0 } from '@aperiodic-io/leader0-client/gateway';
import { Leader0Saver } from '@aperiodic-io/leader0-client/langgraph';
import { deltaChannelHistoryTests, validate } from '@langchain/langgraph-checkpoint-validation';

const leader0 = new Leader0({ url: process.env.LEADER0_URL, key: process.env.LEADER0_KEY });
let n = 0;
const suite = { checkpointerName: 'Leader0Saver', createCheckpointer: () => new Leader0Saver(leader0, { prefix: `conformance-ts/${n++}` }) };
validate(suite);
deltaChannelHistoryTests(suite);
