# Quickstart

From a key to a session appended, read back and followed as it grows: with `curl`, with the
`precog` command, in TypeScript and in Python.

Every command and program on this page is run as it is printed here, against three
`precog-node` processes and the service's gateway, by the scenario "The quickstart's commands
do what it says" (`crates/cluster/tests/acceptance/features/clients.feature`). A block that
follows a stream runs until you interrupt it.

## What you hold

The service's URL, and a key: `pk_<tenant>_<key>_<secret>`. The key opens the streams whose
names start with your tenant's id and a slash, and nothing else. On this page the tenant is
`acme`, so its streams are `acme/...`; a stream exists once something is appended to it.
Every block here reads the two from the environment:

```text
PRECOG_URL=https://<the service>
PRECOG_KEY=pk_acme_<key>_<secret>
```

A session is one stream. Each request of the session is appended whole, as one event; the
service stores what the request adds to the ones before it, and gives every event back
whole. An append is answered once the event is on two nodes' disks.

## curl

Append an event (the body is the event, whatever its bytes), and get where it is stored:

```sh
curl -sSf -X POST "$PRECOG_URL/v1/streams/acme/hello/events" \
  -H "Authorization: Bearer $PRECOG_KEY" \
  --data-binary '{"role":"user","content":"hello from curl"}'
```

```json
{"epoch":1795419701882271098,"seq":0,"writer":"http-18ea9aaedd69fbe5"}
```

Read the session from its start. The answer's `cursor` is the position after its events:
give it back as `?cursor=` to read on, and an answer with no events is the end, for now.

```sh
curl -sSf "$PRECOG_URL/v1/streams/acme/hello/events" -H "Authorization: Bearer $PRECOG_KEY"
```

```json
{"cursor":"eyJ...","events":[{"epoch":1795419701882271098,"seq":0,"text":"{\"role\":\"user\",\"content\":\"hello from curl\"}","time_us":1795419701882000,"writer":"http-18ea9aaedd69fbe5"}]}
```

An event's body is `text` when it is UTF-8, else `base64`.

Follow it: the same pages as server-sent events, then each new event as it is stored. A
message's `id` is its page's cursor, so `?cursor=` (or a `Last-Event-ID` header) goes on
after a connection that dropped.

```sh tail
curl -sSf -N "$PRECOG_URL/v1/streams/acme/hello/tail" -H "Authorization: Bearer $PRECOG_KEY"
```

## The `precog` command

`cargo build -p precog-gateway` builds it (`target/debug/precog`). It reads `PRECOG_URL` and
`PRECOG_KEY` (and `PRECOG_CA`, a PEM file, if the service's certificate is under a CA of
your own), and prints the service's JSON.

```sh
echo '{"role":"user","content":"hello from the CLI"}' | precog append acme/hello
precog read acme/hello
precog ls
precog usage
```

`read` prints a page a line, to the end of the stream; `--cursor` takes a page's `cursor`.
`precog rm acme/hello` deletes the stream. `tail` prints the pages and then each new one, and
connects again by itself from the last page it printed:

```sh tail
precog tail acme/hello
```

## TypeScript

`clients/typescript` in this repository: one file over `fetch`, no dependencies (Node 20.3
or later, Deno, Bun; not a browser's page, where the key would be anyone's). An `epoch` is
nanoseconds since 1970, past what a `number` holds exactly: the SDK gives it as a `bigint`.
It is not on npm yet: use it from a checkout, as `node_modules/precog`.

```js
import { Precog } from 'precog';

const precog = new Precog({ url: process.env.PRECOG_URL, key: process.env.PRECOG_KEY });
const text = (event) => new TextDecoder().decode(event.body);

const at = await precog.append('acme/hello', JSON.stringify({ role: 'user', content: 'hello from TypeScript' }));
console.log('stored as', at.writer, String(at.epoch), at.seq);

// the session so far, a page at a time
let page = await precog.read('acme/hello');
while (page.events.length > 0) {
  for (const event of page.events) console.log('read', text(event));
  page = await precog.read('acme/hello', { cursor: page.cursor });
}

// the session from its start, then each new event as it is stored
for await (const next of precog.tail('acme/hello')) {
  for (const event of next.events) console.log('tail', text(event));
  break; // (without this it follows the session until the program ends)
}
```

## Python

`clients/python/precog.py` in this repository: one module over the standard library (Python
3.10 or later), and the codec its `writer` encodes with, a shared library. It is not on PyPI
yet. Install a wheel, which carries the codec built for its platform (Linux x86-64 and
aarch64, macOS arm64 and x86-64, Windows x86-64): CI's `wheels` job uploads one a platform, or
`pip install clients/python` builds one for yours (it needs cargo). Without a wheel, put
`clients/python` on `PYTHONPATH` once `clients/codec/build.sh` has put the library there, or
name the library in `PRECOG_CODEC`.

```python
import json
import os

from precog import Precog

precog = Precog(os.environ["PRECOG_URL"], os.environ["PRECOG_KEY"])

at = precog.append("acme/hello", json.dumps({"role": "user", "content": "hello from Python"}))
print("stored as", at["writer"], at["epoch"], at["seq"])

# the session so far, a page at a time
page = precog.read("acme/hello")
while page.events:
    for event in page.events:
        print("read", event.body.decode())
    page = precog.read("acme/hello", page.cursor)

# the session from its start, then each new event as it is stored
for page in precog.tail("acme/hello"):
    for event in page.events:
        print("tail", event.body.decode())
    break  # (without this it follows the session until the program ends)
```

## Owning a stream

An agent that owns its session's stream gives its events dense sequence numbers (0, 1, 2 and
on), and an agent that claims the stream later (the session resumed elsewhere) fences it: the
first one's next append is refused. Through the service's gateway, which holds the owner for
the claim ([`OWNED-AND-FORKS.md`](OWNED-AND-FORKS.md)):

```js owned
import { Precog } from 'precog';

const precog = new Precog({ url: process.env.PRECOG_URL, key: process.env.PRECOG_KEY });
const owner = await precog.claim('acme/session-ts'); // every event below owner.nextSeq is acknowledged
const at = await owner.append(JSON.stringify({ role: 'user', content: 'hello' })); // { epoch, seq, next_seq }
await owner.append('{"role":"assistant"}', { expectSeq: owner.nextSeq }); // only at that number
console.log('claimed at', String(owner.epoch), 'first event', at.seq, 'next', owner.nextSeq);
// another process that kept the claim's epoch: precog.owner('acme/session-ts', owner.epoch)
```

```python owned
import json
import os

from precog import Precog

precog = Precog(os.environ["PRECOG_URL"], os.environ["PRECOG_KEY"])
owner = precog.claim("acme/session-py")  # every event below owner.next_seq is acknowledged
at = owner.append(json.dumps({"role": "user", "content": "hello"}))  # epoch, seq, next_seq
owner.append('{"role": "assistant"}', expect_seq=owner.next_seq)  # only at that number
print("claimed at", owner.epoch, "first event", at["seq"], "next", owner.next_seq)
# another process that kept the claim's epoch: precog.owner("acme/session-py", owner.epoch)
```

`claim(stream, encode=True)` (TypeScript: `{ encode: true }`) sends each event encoded. An
owner's append is sent again only after 429. Its refusals:

| Status, code | TypeScript and Python | What to do |
|---|---|---|
| 409 `fenced` | `Fenced` (`epoch`: the newer claim's) | Another claim took the stream: stop, or claim again knowing it fences that one |
| 409 `reclaim` | `Reclaim` | The gateway holds no owner of your claim (it restarted): nothing was stored; claim again |
| 409 `seq_mismatch` | `SeqMismatch` (`nextSeq` / `next_seq`) | The stream is not where you expected: nothing was stored |
| 404 `deleted` | `Deleted` (`deletedBelow` / `deleted_below`) | The stream was deleted |

The SDKs never claim again by themselves: a claim fences whoever claimed since, so whether to
is yours to decide. Send each stream's requests to one gateway (the service routes by stream):
a `Reclaim` then follows only a gateway's restart.

## What the SDKs do for you

- **A tail goes on.** When its connection drops, or says nothing for 45 seconds (the service
  says "nothing new" every 15), it connects again from the position after the last page it
  gave you: no event is lost and none comes twice. Keep `page.cursor` if your program must
  go on after a restart of its own.
- **An append is stored at least once.** The service gives an append over HTTP no identity,
  so the SDKs send one again only when the service refused it before storing it (429, over
  your rate). An append that fails any other way (503, a connection lost) may be stored:
  whether to send it again is yours to decide, and a second copy is a second event.
- **A refusal is an error of its own type**, with the service's words as its message:

  | Status | TypeScript and Python | What to do |
  |---|---|---|
  | 401 | `Unauthorized` | The key is unknown or revoked: get another |
  | 403 | `Forbidden` | The stream is not under your tenant's id |
  | 429 | `RateLimited` | Over your append rate, still after the retries: slow down |
  | 507 | `QuotaExceeded` | At your quota of stored bytes: delete streams |
  | others | `PrecogError` (`status`) | 503: the cluster did not answer in time |

  The `precog` command ends with status 1 and one line that starts with the status
  (`precog: 401 Unauthorized: ...`).

The requests themselves, their limits and what the service holds for them are in
[`ARCHITECTURE.md`](ARCHITECTURE.md), "The HTTP door".

Agent mailboxes, request/reply, sessions and checkpoints are conventions of the Rust SDK over
the nodes' own protocol: [`clients/rust/README.md`](../clients/rust/README.md), "Agents".
