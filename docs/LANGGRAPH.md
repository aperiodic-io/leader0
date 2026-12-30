# A LangGraph checkpointer

A [LangGraph](https://docs.langchain.com/oss/python/langgraph/persistence) graph compiled with a
checkpointer stores a checkpoint of its thread at each step, and goes on from the last one: after
an interrupt that waits for a person, after a crash, in another process. `Leader0Saver` is that
checkpointer on a [Leader0 gateway](QUICKSTART.md): what it stored is on the disks of a majority of
the stream's nodes. It is in the Python SDK, for Python 3.11 and newer, and in the TypeScript SDK. It is tested with
`langgraph` 1.3.6 and `langgraph-checkpoint` 4.4.2, and with `@langchain/langgraph` 1.8.2 and
`@langchain/langgraph-checkpoint` 1.2.3, whose own conformance suites run in CI against a real
gateway.

## Use

```sh
pip install langgraph 'leader0-client[langgraph]'
```

```python
import os

from leader0_client.gateway import Leader0
from leader0_client.langgraph import Leader0Saver

saver = Leader0Saver(Leader0(os.environ["LEADER0_URL"], os.environ["LEADER0_KEY"]))
graph = builder.compile(checkpointer=saver)
graph.invoke(inputs, {"configurable": {"thread_id": "thread-1"}})
```

```sh
npm install @langchain/langgraph @langchain/langgraph-checkpoint @langchain/core @aperiodic-io/leader0-client
```

```js
import { Leader0 } from '@aperiodic-io/leader0-client/gateway';
import { Leader0Saver } from '@aperiodic-io/leader0-client/langgraph';

const leader0 = new Leader0({ url: process.env.LEADER0_URL, key: process.env.LEADER0_KEY });
const graph = builder.compile({ checkpointer: new Leader0Saver(leader0) });
await graph.invoke(inputs, { configurable: { thread_id: 'thread-1' } });
```

A thread is of one language: each LangGraph writes values in a format of its own, so give the two
different prefixes. The [quickstart](QUICKSTART.md#a-langgraph-checkpointer) has an example of each that runs as it is: a graph
that waits for an approval, and another process that gives it. Python's async methods are there too
(`graph.ainvoke`): each waits for its answer in a thread of asyncio's.

## One run at a time

Two processes may go on from the same checkpoint: a request sent again, a worker taken for dead.
By default both runs are stored, as with LangGraph's own checkpointers, and the thread's latest is
whichever checkpoint has the greatest id. With `exclusive=True` one of them wins:

```python
from leader0_client.langgraph import CheckpointConflict

graph = builder.compile(checkpointer=Leader0Saver(leader0, exclusive=True))
try:
    graph.invoke(inputs, config, durability="sync")
except CheckpointConflict:
    ...  # another run went on with the thread: read it again before going on
```

In TypeScript: `new Leader0Saver(leader0, { exclusive: true })`, and `durability: 'sync'` in the
config. A checkpoint is then stored only on the latest one of its thread and namespace, whichever
process or gateway the runs use. With `"sync"` durability, the run that is refused stores no
checkpoint after the one they shared.

- **Say `durability="sync"`.** The refused run then stops before its next step. LangGraph's default
  stores checkpoints while the steps run on, and `"exit"` only at the end: such a run is refused too,
  but may have run every step before it is told, and the checkpoints its subgraphs made meanwhile
  stay in the thread. A subgraph that keeps a state of its own (`checkpointer=True`) may then go on
  from them in the run that won.
  A replay through a subgraph that keeps a state of its own (`checkpointer=True`) needs `"sync"` too:
  else the subgraph's checkpoint may come before the replay's, and is refused.
- **It refuses a checkpoint, not the work before it.** Two processes that resume one interrupt both
  run its node, until one is refused. Do what must happen once behind a check of your own (a
  [journal](QUICKSTART.md#an-agents-tool-calls-each-recorded-once) records a tool call once).
- A replay from an older checkpoint forks the thread, and is stored, but not with `"exit"`: LangGraph
  then does not say that it is one, and it is refused as a second run's. New input, a resume or
  `update_state` addressed to an older checkpoint is refused.
- A checkpoint's id is a time, and the latest is the greatest. A machine whose clock is behind the
  thread's latest checkpoint is refused until it has caught up.

## What it keeps

A JSON stream of the gateway's [Durable Streams door](DURABLE-STREAMS.md) for each thread, under the
key's first prefix: `langgraph/<thread_id>` (`langgraph` is the constructor's `prefix`; an id that is
long, or has other characters than letters, digits, `.`, `_` and `-`, is there as its SHA-256).

- Its messages are the thread's records in order: checkpoints of every namespace with the values of
  the channels that changed, tasks' writes, and what was dropped. Values are as LangGraph's
  serializer writes them (`serde`). A record over 1 MiB is in parts.
- About every MiB, or four times its own size if that is more, there is a record of the thread's
  state: its latest checkpoints and what they need. A process that opens the thread reads from
  there, not from its start.
- Every append names the end this process read, so what it holds of a thread is what the stream
  says. An append whose answer was lost is looked for before it is sent again.
- Every append is also the next batch of the producer whose batch this process read last
  (`Producer-Id`, `Producer-Seq`; its id and seq are in each message). A thread deleted and begun
  again is a new stream, whose offsets start again and which knows none of the old one's
  producers: a process that still holds the old one is refused, though the new one ends where it
  read the old one to end, and reads the thread again. Where a process has no producer of
  the thread's to go on from, it begins a new one, and until a process of this release has written
  to the thread its offset alone stands for it, as before:
  - a thread whose records were all written by an older release of the saver;
  - a thread whose latest state record, and every record after it, were written by an older
    release (a process opens the thread there, and reads no producer);
  - a copied thread (`copy_thread`, Python's) until its own `copy` record is stored: a copy holds
    its source's records, whose producers it does not know.

## What it does not

- **Retention must leave the threads alone.** It cuts a stream by age or size, and knows nothing of
  checkpoints: put them in a class with no retention, and call `delete_thread`. The class takes
  owned streams, so it cannot have `"extents": true`. `leader0-gateway-community dev` needs none of
  this.
- An older checkpoint, a listing (`get_state_history`), `prune` and `delete_for_runs` read the thread
  from its start. A listing of every thread (`list(None)`) reads each.
- What `prune` and `delete_for_runs` drop is no longer answered, but its bytes stay until the thread
  is deleted.
- A process keeps the threads it used last in memory (`threads`, 64), each as far as it has read it.
- A delete whose answer is lost raises, and is not sent again: another process may have begun the
  thread again by then.
- Do not delete a thread that a run is using: the run may go on in the thread that takes its place.
- `copy_thread`, `prune` and `delete_for_runs` are Python's: LangGraph's TypeScript interface has none.
- A listing of every thread, and `delete_for_runs`, need a key of one prefix.
- LangGraph's beta `TranscriptChannel` is not supported.
- A process that dies between the parts of a record over 1 MiB leaves them in the thread. They are
  never answered, and each later state record carries them.
- A process that held a thread while more than 1,024 batches were written to it, and appends
  once a gateway has taken the thread over since, has the gateway read the thread's whole log
  to judge its producer's batch (it is older than the door keeps of it), and the thread's other
  requests wait: about half a second for a thread of 64 MiB, on a debug build. It is refused
  after, as before, and reads the thread again.
- One gateway serves a thread at a time. Two take it over from each other at every append: right,
  but slower.
