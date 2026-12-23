# Quickstart: the HTTP door

The gateway is a door for clients with no SDK: it appends, reads and follows sessions over
HTTP, in front of one leader0 node. This page goes from nothing to a session appended, read back
and followed as it grows: with `curl`, with the `leader0` command, in TypeScript and in Python.
(The SDKs that talk to the node directly are in [`clients/`](../clients).)

## On your machine

One command runs a node and its door in one process, with no config:

```sh
cargo run --release -p leader0-gateway-community -- dev
```

It prints what the rest of this page reads, and the viewer's link:

```text
leader0 dev: a node under ./.leader0 and its door at http://127.0.0.1:8080

export LEADER0_URL=http://127.0.0.1:8080
export LEADER0_KEY=dev_<32 hex digits>

The key reaches the streams under dev/. The viewer: http://127.0.0.1:8080/ui
```

Paste the two `export` lines into another shell. The key reaches the streams whose names start
with `dev/`, and nothing else. A stream exists once something is appended to it. A restart serves
the same key and keeps the streams, under `./.leader0`. The door listens on a loopback address
alone; `--http 0.0.0.0:8080 --listen` serves beyond the machine, and whoever reaches it with the
key reads and writes the streams.

A session is one stream. Each request of a session is appended whole, as one event; the gateway
stores what the request adds to the ones before it, and gives every event back whole. An append
is answered once the event is on the node's disk.

## curl

Append an event (the body is the event, whatever its bytes), and get where it is stored:

```sh
curl -sSf -X POST "$LEADER0_URL/v1/streams/dev/hello/events" \
  -H "Authorization: Bearer $LEADER0_KEY" \
  --data-binary '{"role":"user","content":"hello from curl"}'
```

```json
{"epoch":1795419701882271098,"seq":0,"writer":"http-18ea9aaedd69fbe5"}
```

Read the session from its start. The answer's `cursor` is the position after its events: give it
back as `?cursor=` to read on. An answer with no events is the end, for now.

```sh
curl -sSf "$LEADER0_URL/v1/streams/dev/hello/events" -H "Authorization: Bearer $LEADER0_KEY"
```

```json
{"cursor":"eyJ...","events":[{"epoch":1795419701882271098,"seq":0,"text":"{\"role\":\"user\",\"content\":\"hello from curl\"}","time_us":1795419701882000,"writer":"http-18ea9aaedd69fbe5"}]}
```

An event's body is `text` when it is UTF-8, else `base64`.

Follow it: the same pages as server-sent events, then each new event as it is stored. A message's
`id` is its page's cursor, so `?cursor=` (or a `Last-Event-ID` header) goes on after a connection
that dropped.

```sh
curl -sSf -N "$LEADER0_URL/v1/streams/dev/hello/tail" -H "Authorization: Bearer $LEADER0_KEY"
```

Export it for an eval tool, as JSON Lines, a row an event (the body itself where it is JSON):

```sh
curl -sSf "$LEADER0_URL/v1/streams/dev/hello/export" -H "Authorization: Bearer $LEADER0_KEY"
```

`?format=calls` makes a row a model call of a session the [proxy](PROXY.md) recorded.

## The `leader0` command

`cargo build --release -p leader0-cli` builds it (`target/release/leader0`). It reads
`LEADER0_URL` and `LEADER0_KEY` (and `LEADER0_CA`, a PEM file, if the door's certificate is
under a CA of your own), and prints the door's JSON.

```sh
echo '{"role":"user","content":"hello from the CLI"}' | leader0 append dev/hello
leader0 read dev/hello        # a page a line, to the end of the stream (--cursor: from there)
leader0 ls
leader0 tail dev/hello        # then each new event; reconnects by itself
```

`leader0 export dev/ > sessions.jsonl` exports every stream under a prefix (`--format calls`,
`--from-ms`, `--to-ms`); DuckDB makes Parquet of it:
`duckdb -c "COPY (FROM read_json('sessions.jsonl')) TO 'sessions.parquet'"`.
`leader0 rm dev/hello` deletes a stream.

## TypeScript

The SDK's gateway client is `@aperiodic-io/leader0-client/gateway`: one file over `fetch`, no
dependencies. It is not on npm yet: install it from a checkout
(`npm install <checkout>/clients/typescript`). Do not use it in a browser's page, where the key
would be anyone's. An `epoch` is nanoseconds since 1970, past what a `number` holds exactly, so
it is a `bigint`.

```js
import { Leader0 } from '@aperiodic-io/leader0-client/gateway';

const leader0 = new Leader0({ url: process.env.LEADER0_URL, key: process.env.LEADER0_KEY });
const text = (event) => new TextDecoder().decode(event.body);

const at = await leader0.append('dev/hello', JSON.stringify({ role: 'user', content: 'hello from TypeScript' }));
console.log('stored as', at.writer, String(at.epoch), at.seq);

// the session so far, a page at a time
let page = await leader0.read('dev/hello');
while (page.events.length > 0) {
  for (const event of page.events) console.log('read', text(event));
  page = await leader0.read('dev/hello', { cursor: page.cursor });
}

// the session from its start, then each new event as it is stored
for await (const next of leader0.tail('dev/hello')) {
  for (const event of next.events) console.log('tail', text(event));
  break; // (without this it follows the session until the program ends)
}
```

## Python

The same client, in `leader0_client.gateway` over the standard library (Python 3.10 or later).
It is not on PyPI yet: `pip install <checkout>/clients/python`.

```python
import json
import os

from leader0_client.gateway import Leader0

leader0 = Leader0(os.environ["LEADER0_URL"], os.environ["LEADER0_KEY"])

at = leader0.append("dev/hello", json.dumps({"role": "user", "content": "hello from Python"}))
print("stored as", at["writer"], at["epoch"], at["seq"])

# the session so far, a page at a time
page = leader0.read("dev/hello")
while page.events:
    for event in page.events:
        print("read", event.body.decode())
    page = leader0.read("dev/hello", page.cursor)

# the session from its start, then each new event as it is stored
for page in leader0.tail("dev/hello"):
    for event in page.events:
        print("tail", event.body.decode())
    break  # (without this it follows the session until the program ends)
```

## Owning a stream

An agent that owns its session's stream gives its events dense sequence numbers (0, 1, 2 and on),
and an agent that claims the stream later (the session resumed elsewhere) fences it: the first
one's next append is refused. The gateway holds the owner for the claim
([owned streams](FORKS.md)).

```js
import { Leader0 } from '@aperiodic-io/leader0-client/gateway';

const leader0 = new Leader0({ url: process.env.LEADER0_URL, key: process.env.LEADER0_KEY });
const owner = await leader0.claim('dev/session-ts'); // every event below owner.nextSeq is acknowledged
const at = await owner.append(JSON.stringify({ role: 'user', content: 'hello' })); // { epoch, seq, next_seq }
await owner.append('{"role":"assistant"}', { expectSeq: owner.nextSeq }); // only at that number
console.log('claimed at', String(owner.epoch), 'first event', at.seq, 'next', owner.nextSeq);
// another process that kept the claim's epoch: leader0.owner('dev/session-ts', owner.epoch)
```

```python
import json
import os

from leader0_client.gateway import Leader0

leader0 = Leader0(os.environ["LEADER0_URL"], os.environ["LEADER0_KEY"])
owner = leader0.claim("dev/session-py")  # every event below owner.next_seq is acknowledged
at = owner.append(json.dumps({"role": "user", "content": "hello"}))  # epoch, seq, next_seq
owner.append('{"role": "assistant"}', expect_seq=owner.next_seq)  # only at that number
print("claimed at", owner.epoch, "first event", at["seq"], "next", owner.next_seq)
# another process that kept the claim's epoch: leader0.owner("dev/session-py", owner.epoch)
```

An owner's append is sent again only after 429. Its refusals:

| Status, code | TypeScript and Python | What to do |
|---|---|---|
| 409 `fenced` | `Fenced` (`epoch`: the newer claim's) | Another claim took the stream: stop, or claim again knowing it fences that one |
| 409 `reclaim` | `Reclaim` | The gateway holds no owner of your claim (it restarted): nothing was stored; claim again |
| 409 `seq_mismatch` | `SeqMismatch` (`nextSeq` / `next_seq`) | The stream is not where you expected: nothing was stored |
| 404 `deleted` | `Deleted` (`deletedBelow` / `deleted_below`) | The stream was deleted |

The SDKs never claim again by themselves: a claim fences whoever claimed since, so whether to is
yours to decide. If you run more than one gateway, send each stream's requests to one of them, so
that a `Reclaim` follows only a gateway's restart.

### Fork a session

A fork copies an owned stream's first `at` events into a new owned stream, then writes a fork
event `{"at":N,"from":"<stream>","type":"fork"}` at `at`; the fork's own events go on at
`at + 1`. It returns the fork's owner, or `null` / `None` if the stream already is this fork
(claim it to write). A fork cut short goes on from where it got to when asked again. See
[forks](FORKS.md).

```js
import { Leader0 } from '@aperiodic-io/leader0-client/gateway';

const leader0 = new Leader0({ url: process.env.LEADER0_URL, key: process.env.LEADER0_KEY });
// the session above after its first 2 events: they, the fork event at 2, then its own
const fork = await leader0.fork({ from: 'dev/session-ts', at: 2, to: 'dev/session-ts-alt' });
await fork?.append('{"role":"user","content":"a different turn"}'); // at sequence number 3
console.log('forked, next', fork?.nextSeq);
```

```python
import os

from leader0_client.gateway import Leader0

leader0 = Leader0(os.environ["LEADER0_URL"], os.environ["LEADER0_KEY"])
fork = leader0.fork("dev/session-py", 2, "dev/session-py-alt")
print("forked, next", fork.next_seq if fork else None)
```

```sh
leader0 fork dev/session-ts --at 1 dev/session-ts-cli   # {"epoch":...,"next_seq":2}
```

Refused: 403 `Forbidden` (a stream your key does not reach); 409 `ForkRefused`, whose `code` says
why: `not_owned`, `beyond_end`, `conflict` or `exists` ([what each means](FORKS.md#forks)).

## An agent's tool calls, each recorded once

An agent's journal claims its session's stream and records each tool call's result in it. Run
again (a restart, or a second replica of the agent), it returns a recorded result instead of
calling the tool, and a replica that a newer one superseded is refused at its next step: its
result is never recorded, and the live replica makes the call itself.

```js
import { Leader0 } from '@aperiodic-io/leader0-client/gateway';

const leader0 = new Leader0({ url: process.env.LEADER0_URL, key: process.env.LEADER0_KEY });
const journal = await leader0.journal('dev/agent-ts');
const weather = await journal.step('weather', async () => ({ city: 'Lisbon', sky: 'clear' })); // runs once
const again = await (await leader0.journal('dev/agent-ts')).step('weather', async () => ({ sky: 'never asked' }));
console.log('recorded', JSON.stringify(weather), 'replayed', JSON.stringify(again));
```

```python
import os

from leader0_client.gateway import Leader0

leader0 = Leader0(os.environ["LEADER0_URL"], os.environ["LEADER0_KEY"])
journal = leader0.journal("dev/agent-py")
weather = journal.step("weather", lambda: {"city": "Lisbon", "sky": "clear"})  # runs once
again = leader0.journal("dev/agent-py").step("weather", lambda: {"sky": "never asked"})
print("recorded", weather, "replayed", again)
```

A step is recorded once; its tool runs again only where a run's result was never recorded (a
superseded replica's, or one whose answer was lost). Make a tool that acts on the world
idempotent, or have it check before it acts. A `Fenced` journal stops; after `Reclaim` or a
failure whose outcome is not known, take a new journal: it reads what was recorded.

## An OpenAI Agents SDK session

`Leader0Session` (Python, `leader0_client.openai_agents`) keeps an
[OpenAI Agents SDK](https://openai.github.io/openai-agents-python/sessions/) agent's conversation
in a stream, one a session id: pass it to `Runner.run(agent, input, session=session)`. A session
that only reads fences no one. It claims the stream at its first add or pop, so a process that
adds to the session later supersedes the one before: that one's next turn is refused (`Fenced`),
and nothing of it is stored. A turn that read the history before another process added to it is
refused its claim (`SeqMismatch`), and that session stays refused: take a new one, and run the
turn again. Two processes never interleave silently.

```python
import asyncio
import os

from leader0_client.gateway import Leader0
from leader0_client.openai_agents import Leader0Session

leader0 = Leader0(os.environ["LEADER0_URL"], os.environ["LEADER0_KEY"])


async def main():
    session = Leader0Session("dev/chat-py", leader0)  # Runner.run(agent, "hello", session=session)
    await session.add_items([{"role": "user", "content": "hello"}, {"role": "assistant", "content": "hi"}])
    print("popped", await session.pop_item())
    print("history", await Leader0Session("dev/chat-py", leader0).get_items())  # another process


asyncio.run(main())
```

The stream holds `{"items": [...]}` for each `add_items`, and a marker for each `pop_item` and
`clear_session`: the history is what they add up to. An add whose answer was lost is looked for
before it is sent again, so the items are stored once.

## A Claude Agent SDK session store

`Leader0SessionStore` is a
[session store](https://code.claude.com/docs/en/agent-sdk/session-storage) for the Claude Agent
SDK: with `ClaudeAgentOptions(session_store=store)` in Python, and `sessionStore: store` in
TypeScript's options, the SDK mirrors each session's transcript to streams, and resumes it from
them on another machine. What the SDK does with it, in Python:

```python
import asyncio
import os
import uuid

from leader0_client.claude_agent_sdk import Leader0SessionStore
from leader0_client.gateway import Leader0

leader0 = Leader0(os.environ["LEADER0_URL"], os.environ["LEADER0_KEY"])


def entry(kind, text):
    return {"type": kind, "uuid": str(uuid.uuid4()), "message": {"role": kind, "content": text}}


async def main():
    key = {"project_key": "-home-me-project", "session_id": str(uuid.uuid4())}
    await Leader0SessionStore(leader0).append(key, [entry("user", "hello"), entry("assistant", "hi")])

    store = Leader0SessionStore(leader0)  # another machine
    latest = max(await store.list_sessions(key["project_key"]), key=lambda s: s["mtime"])
    print("the latest is this one:", latest["session_id"] == key["session_id"])
    print([e["message"]["content"] for e in await store.load(key)])


asyncio.run(main())
```

In TypeScript (either reads the other's sessions):

```js
import { Leader0SessionStore } from '@aperiodic-io/leader0-client/claude-agent-sdk';
import { Leader0 } from '@aperiodic-io/leader0-client/gateway';

const leader0 = new Leader0({ url: process.env.LEADER0_URL, key: process.env.LEADER0_KEY });
const entry = (type, text) => ({ type, uuid: crypto.randomUUID(), message: { role: type, content: text } });
const key = { projectKey: '-home-me-project', sessionId: crypto.randomUUID() };
await new Leader0SessionStore(leader0).append(key, [entry('user', 'hello'), entry('assistant', 'hi')]);

const store = new Leader0SessionStore(leader0); // another machine
const [latest] = (await store.listSessions(key.projectKey)).sort((a, b) => b.mtime - a.mtime);
console.log('the latest is this one:', latest.sessionId === key.sessionId);
console.log((await store.load(key)).map((e) => e.message.content));
```

With an agent, what it keeps and what it does not: [CLAUDE-AGENT-SDK.md](CLAUDE-AGENT-SDK.md).

## A LangGraph checkpointer

`Leader0Saver` is a
[checkpointer](https://docs.langchain.com/oss/python/langgraph/persistence) for LangGraph. A graph
that waits for an approval is resumed by another process, from the thread's stream. In
Python (3.11 and newer, `pip install langgraph 'leader0-client[langgraph]'`):

```python
import operator
import os
import uuid
from typing import Annotated, TypedDict

from langgraph.graph import START, StateGraph
from langgraph.types import Command, interrupt

from leader0_client.gateway import Leader0
from leader0_client.langgraph import Leader0Saver

leader0 = Leader0(os.environ["LEADER0_URL"], os.environ["LEADER0_KEY"])


class Thread(TypedDict):
    said: Annotated[list[str], operator.add]


def approve(thread):
    return {"said": [f"approved: {interrupt(thread['said'][-1])}"]}


builder = StateGraph(Thread).add_node("approve", approve).add_edge(START, "approve")
thread = {"configurable": {"thread_id": str(uuid.uuid4())}}

graph = builder.compile(checkpointer=Leader0Saver(leader0, exclusive=True))
waits = graph.invoke({"said": ["deploy"]}, thread, durability="sync")
print("waits for:", waits["__interrupt__"][0].value)

graph = builder.compile(checkpointer=Leader0Saver(leader0, exclusive=True))  # another process
print(graph.invoke(Command(resume="yes"), thread, durability="sync")["said"])
```

In TypeScript (`npm install @langchain/langgraph @langchain/langgraph-checkpoint @langchain/core @aperiodic-io/leader0-client`):

```js
import { Leader0 } from '@aperiodic-io/leader0-client/gateway';
import { Leader0Saver } from '@aperiodic-io/leader0-client/langgraph';
import { Annotation, Command, START, StateGraph, interrupt } from '@langchain/langgraph';

const leader0 = new Leader0({ url: process.env.LEADER0_URL, key: process.env.LEADER0_KEY });
const Thread = Annotation.Root({ said: Annotation({ reducer: (a, b) => a.concat(b), default: () => [] }) });
const approve = (thread) => ({ said: [`approved: ${interrupt(thread.said.at(-1))}`] });
const builder = new StateGraph(Thread).addNode('approve', approve).addEdge(START, 'approve');
const thread = { configurable: { thread_id: crypto.randomUUID() }, durability: 'sync' };

const graph = builder.compile({ checkpointer: new Leader0Saver(leader0, { exclusive: true }) });
const waits = await graph.invoke({ said: ['deploy'] }, thread);
console.log('waits for:', waits.__interrupt__[0].value);

const other = builder.compile({ checkpointer: new Leader0Saver(leader0, { exclusive: true }) }); // another process
console.log((await other.invoke(new Command({ resume: 'yes' }), thread)).said);
```

What `exclusive` does, what it keeps and what it does not: [LANGGRAPH.md](LANGGRAPH.md).

## Running a gateway beside a node

`dev` is a node and a door in one process. To run them apart, start the
[agents' node](SESSION-LOG.md#run-a-node-for-sessions) and point a gateway at it:

```json
{
  "listen_http": "127.0.0.1:8080",
  "nodes": ["tcp://127.0.0.1:7000"],
  "node_token": "<the node config's token>",
  "tokens": [{"token": "tok-acme", "prefixes": ["acme/"]}]
}
```

```sh
cargo run --release -p leader0-gateway-community -- --config gateway.json
```

The door stores long context a session re-sends once, where the stream's class on the node sets
`"extents": true` (retention then keeps what a kept event needs). Set it only for streams that
take plain appends, proxy recordings or OTLP: a stream of such a class takes no owner, so
claims, forks, journals, `Leader0Session`, `Leader0SessionStore` and `Leader0Saver` fail there (503). Give those another class. `tls` (a certificate and key) serves the door over HTTPS.

### Durable Streams through more than one gateway

Any gateway may serve a stream of the Durable Streams door (`/v1/stream/{name}`), and a read marked
`Stream-Up-To-Date` holds every write acknowledged before it began, through whichever gateway. It
is still best to route each stream's requests to one gateway. The gateway a stream's request goes
to takes the stream over from the one that had it, and:

- a takeover reads the stream from its last checkpoint ([what it costs](DURABLE-STREAMS.md#what-it-costs));
- a read does this too, whatever its token, once a second at most for each gateway;
- a writer can get a 503 if another gateway takes the stream again while the writer's own gateway
  reloads it: likelier with more gateways and longer logs. Send it again, as a producer
  (`Producer-Id`) if it must be stored once.

Not built: a read that proves the stream's end at the nodes without taking the stream over. It
would be needed where several gateways must serve one stream's readers while it is written, and
takes a step of its own in the nodes' protocol, with its model.

## Other tools

Many tools need only configuration to send to the gateway. Each page prints it, and CI runs it
as printed: [OTLP exporters and SDKs](integrations/OTLP.md),
[collectors, AI gateways and voice frameworks](integrations/OTLP-GATEWAYS.md) and
[agent apps](integrations/OTLP-APPS.md). [Durable Streams clients](integrations/DURABLE-STREAMS.md)
work with it too.

### Durable Streams through more than one gateway

Any gateway may serve a stream of the Durable Streams door (`/v1/stream/{name}`), and a read marked
`Stream-Up-To-Date` holds every write acknowledged before it began, through whichever gateway. It
is still best to route each stream's requests to one gateway. The gateway a stream's request goes
to takes the stream over from the one that had it, and:

- a takeover reads the stream from its last checkpoint ([what it costs](DURABLE-STREAMS.md#what-it-costs));
- a read does this too, whatever its token, once a second at most for each gateway;
- a writer can get a 503 if another gateway takes the stream again while the writer's own gateway
  reloads it: likelier with more gateways and longer logs. Send it again, as a producer
  (`Producer-Id`) if it must be stored once.

Not built: a read that proves the stream's end at the nodes without taking the stream over. It
would be needed where several gateways must serve one stream's readers while it is written, and
takes a step of its own in the nodes' protocol, with its model.

## Other tools

Many tools need only configuration to send to the gateway. Each page prints it, and CI runs it
as printed: [OTLP exporters and SDKs](integrations/OTLP.md),
[collectors, AI gateways and voice frameworks](integrations/OTLP-GATEWAYS.md) and
[agent apps](integrations/OTLP-APPS.md). [Durable Streams clients](integrations/DURABLE-STREAMS.md)
work with it too.

## What the SDKs do for you

- **A tail goes on.** When its connection drops, or says nothing for 45 seconds (the door says
  "nothing new" every 15), it connects again from the position after the last page it gave you:
  no event is lost and none comes twice. Keep `page.cursor` if your program must go on after a
  restart of its own.
- **An append is stored at least once.** The door gives an append over HTTP no identity, so the
  SDKs send one again only when the door refused it before storing it (429). An append that fails
  any other way (503, a connection lost) may be stored: whether to send it again is yours to
  decide, and a second copy is a second event. The native SDKs' producers append exactly once.
- **A refusal is an error of its own type**, with the door's words as its message: 401
  `Unauthorized` (an unknown key), 403 `Forbidden` (a stream your key does not reach), and
  `Leader0Error` (`status`) for the others. The `leader0` command ends with status 1 and one line
  that starts with the status.

The door serves one prefix-scoped token per entry of its config. Per-customer keys, rates, quotas
and usage metering are not part of this repository.

Agent mailboxes, request and reply, sessions and checkpoints over the node's own protocol are in
the Rust SDK's agent features (`leader0-client-agents`).
