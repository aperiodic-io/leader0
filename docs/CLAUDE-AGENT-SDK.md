# A Claude Agent SDK session store

The [Claude Agent SDK](https://code.claude.com/docs/en/agent-sdk/overview) writes a session's
transcript to its machine's disk. Given a
[session store](https://code.claude.com/docs/en/agent-sdk/session-storage) it mirrors the
transcript there too, and resumes from it on a machine that never saw the session.
`Leader0SessionStore` is that store on a [Leader0 gateway](QUICKSTART.md): what it acknowledged is
on the disks of a majority of the stream's nodes. It is in the Python and the TypeScript SDK,
each of which reads the other's sessions, and is tested with `claude-agent-sdk` 0.2.202 and
`@anthropic-ai/claude-agent-sdk` 0.3.356, whose own conformance suites run in CI against a real
gateway.

## Use

```sh
pip install claude-agent-sdk leader0-client
```

```python
import asyncio
import os

from claude_agent_sdk import ClaudeAgentOptions, ResultMessage, query

from leader0_client.claude_agent_sdk import Leader0SessionStore
from leader0_client.gateway import Leader0

store = Leader0SessionStore(Leader0(os.environ["LEADER0_URL"], os.environ["LEADER0_KEY"]))


async def ask(prompt, **options):
    async for message in query(prompt=prompt, options=ClaudeAgentOptions(session_store=store, **options)):
        if isinstance(message, ResultMessage):
            print(message.result)


asyncio.run(ask("Read this project and remember its name"))
# later, on another machine, in a directory of the same path
asyncio.run(ask("What is the project's name?", continue_conversation=True))
```

```sh
npm install @anthropic-ai/claude-agent-sdk @aperiodic-io/leader0-client
```

```js
import { query } from '@anthropic-ai/claude-agent-sdk';
import { Leader0SessionStore } from '@aperiodic-io/leader0-client/claude-agent-sdk';
import { Leader0 } from '@aperiodic-io/leader0-client/gateway';

const leader0 = new Leader0({ url: process.env.LEADER0_URL, key: process.env.LEADER0_KEY });
const sessionStore = new Leader0SessionStore(leader0);

async function ask(prompt, options = {}) {
  for await (const message of query({ prompt, options: { sessionStore, ...options } })) {
    if (message.type === 'result') console.log(message.result);
  }
}

await ask('Read this project and remember its name');
// later, on another machine, in a directory of the same path
await ask("What is the project's name?", { continue: true });
```

`continue_conversation=True` (`continue: true`) goes on with the project's latest session,
`resume` with one by its id. A project is the working directory's path. The transcript is kept, not the directory's
files. The [quickstart](QUICKSTART.md#a-claude-agent-sdk-session-store) has an example that needs
no model.

## The node's config

Give the store's streams a [class](SESSION-LOG.md#retention-stream-classes) of their own with no
retention, whatever the tenant's other streams have:

```json
"streams": {
  "acme/*": {"retention_ms": 2592000000},
  "acme/claude/*": {}
}
```

Retention cuts a stream's start. Of a session that loses entries, and of an index that loses
sessions, neither says so. A stream cut before its first
[checkpoint](DURABLE-STREAMS.md#what-it-costs), about a MiB, takes no more appends (409): an
index's refusal stops the whole project's sessions. The class must not have
`"extents": true` either (appends fail, 503). `leader0-gateway-community dev` needs none of this.

## What it keeps

JSON streams of the gateway's Durable Streams door, under the key's first prefix (`claude` is the
constructor's `prefix`; a part of a key that is long, or has other characters than letters,
digits, `.`, `_` and `-`, is there as its SHA-256):

| Stream | What it holds |
|---|---|
| `claude/<project>` | the project's index: a record for each batch, `{"session", "ms"}`, with `"sub"` for a subagent's and `"gone"` for a delete |
| `claude/<project>/<session>` | the session's transcript: a message an entry, or `[id, parts, text]` for a part of one over 1 MiB |
| `claude/<project>/<session>/<subpath>` | a subagent's transcript |

- **A batch is stored once.** The SDK gives a batch again when an append failed, and the first may
  have been stored: it goes under the same producer's sequence number, and the gateway stores a
  number once. A batch the gateway refuses for good (400, 409, 413) is dropped, and the ones after
  it are stored.
- **The latest session is the one written last**, by the order of the index's records. Machines
  whose clocks differ do not change it.
- **Whatever is stored is listed.** The index's record is stored before the entries, and a
  delete's after the transcript is gone. A session whose entries never came may be listed, with
  nothing to load: `continue` passes over it.

## What it does not

- The store is a mirror: the agent works on while it is written, but the SDK gives a turn's result
  once each transcript's last batch is stored or given up. A gateway that does not answer holds
  that back, for up to 45 s a transcript in Python and 54 s (three tries) in TypeScript. The SDK drops a batch after
  three failures and says so (a `mirror_error` message). One whose outcome is not known is settled
  before the next; one that never arrived is lost to the store.
- Any gateway serves a store, whole. Route its readers and writers to one where you can: a second
  one [takes each stream over](QUICKSTART.md#durable-streams-through-more-than-one-gateway),
  reading its log again, and may make an append fail (503), which is then tried again.
- Two processes on one session both append to it. Nothing fences the first.
- Nothing expires, given that class: call `delete` (with a `SessionKey`). Do not delete a session an agent is
  writing to: that may leave entries no listing names.
- A listing reads the project's whole index, and the SDK's `list_sessions_from_store` then loads
  each session: the store has no `list_session_summaries` (`listSessionSummaries`).
