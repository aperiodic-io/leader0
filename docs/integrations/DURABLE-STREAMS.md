# Use Durable Streams clients with Leader0

The gateway serves the [Durable Streams protocol](https://github.com/durable-streams/durable-streams)
at `/v1/stream/{name}`, with a token as `Authorization: Bearer`. A name is under your token's
first prefix: with the prefix `dev/`, `/v1/stream/chat` is the stream `dev/chat`.

Each section below is run in CI as printed ([config suite](../../integrations/config-suite)),
at the version it names, against `leader0-gateway-community dev`
([quickstart](../QUICKSTART.md#on-your-machine)), and what it wrote is read back through the
gateway. They read two variables: `LEADER0_URL` (the gateway's HTTP door) and `LEADER0_KEY`.

One gateway must serve a stream's reads and writes: through another, a read may be behind.

## `@durable-streams/client`

<!-- tool: durable-client -->

```console
npm install @durable-streams/client@0.2.7
```

```sh
node app.mjs
node app.mjs  # a restart: its events are stored too
```

```js app.mjs
import { randomUUID } from "node:crypto"

import { DurableStream, IdempotentProducer, stream } from "@durable-streams/client"

const url = process.env.LEADER0_URL + "/v1/stream/chat"
const headers = { Authorization: "Bearer " + process.env.LEADER0_KEY }

const chat = await DurableStream.create({ url, headers, contentType: "application/json" })
await chat.append(JSON.stringify({ n: 1 }))

// A producer's batch is stored once, however often the client sends it: a retry has the same
// producer id, epoch and sequence. So a new run takes a new id, or its first batches would be
// taken for the last run's. A refused batch is reported to `onError`, not thrown by `flush`.
const producer = new IdempotentProducer(chat, "writer-" + randomUUID(), {
  autoClaim: true,
  onError: (error) => {
    console.error(error)
    process.exitCode = 1
  },
})
for (const n of [2, 3, 4]) producer.append(JSON.stringify({ n }))
await producer.flush()

const read = await stream({ url, headers, offset: "-1", live: false })
console.log(JSON.stringify(await read.json()))
```

## TanStack DB (`@durable-streams/state`)

<!-- tool: durable-state -->

```console
npm install @durable-streams/client@0.2.7 @durable-streams/state@0.3.2 @tanstack/db@0.15.2 zod@4.6.7
```

```sh
node app.mjs
```

```js app.mjs
import { DurableStream } from "@durable-streams/client"
import { createStateSchema } from "@durable-streams/state"
import { createStreamDB } from "@durable-streams/state/db"
import { z } from "zod"

const schema = createStateSchema({
  users: { schema: z.object({ id: z.string(), name: z.string() }), type: "user", primaryKey: "id" },
})
const streamOptions = {
  url: process.env.LEADER0_URL + "/v1/stream/state",
  headers: { Authorization: "Bearer " + process.env.LEADER0_KEY },
  contentType: "application/json",
}

const log = await DurableStream.create(streamOptions)
const append = (event) => log.append(JSON.stringify(event))
await append(schema.users.insert({ value: { id: "1", name: "Ada" } }))
await append(schema.users.insert({ value: { id: "2", name: "Bob" } }))
await append(schema.users.update({ value: { id: "1", name: "Ada L" } }))
await append(schema.users.delete({ key: "2" }))

const db = await createStreamDB({ streamOptions, state: schema })
await db.preload()
console.log([...db.collections.users.values()].map((u) => u.name).join(", "))

// What is appended afterwards arrives in the collection.
await append(schema.users.insert({ value: { id: "3", name: "Grace" } }))
while (!db.collections.users.get("3")) await new Promise((done) => setTimeout(done, 50))
console.log(db.collections.users.get("3").name)
db.close()
process.exit(0)
```

In a browser, the gateway must allow your page's origin (`cors_origins`), and the token it
holds reaches every stream of its prefixes: give browsers a token of their own, read-only if
they only read.

## Yjs (`@durable-streams/y-durable-streams`)

<!-- tool: y-durable-streams -->

The Yjs server keeps documents on a Durable Streams server: give it the gateway's URL and your
token. Its optional snapshot webhooks need the protocol's subscription API (`__ds`), which the
gateway does not serve.

The Yjs server checks no credentials of its own: it sends your token with whatever reaches it.
Keep it on loopback or behind your app's authentication, and give it a token limited to the
prefix its documents are under.

```console
npm install @durable-streams/y-durable-streams@0.2.9 yjs@13.6.33 y-protocols@1.0.7 lib0@0.2.117
```

```sh
node app.mjs
```

```js app.mjs
import { YjsProvider } from "@durable-streams/y-durable-streams"
import { YjsServer } from "@durable-streams/y-durable-streams/server"
import * as Y from "yjs"

const start = async () => {
  const server = new YjsServer({
    port: 0,
    dsServerUrl: process.env.LEADER0_URL,
    dsServerHeaders: { Authorization: "Bearer " + process.env.LEADER0_KEY },
    compactionThreshold: 200, // (small, to compact often here; the default is 1 MiB)
  })
  await server.start()
  return server
}
const open = async (server, doc) => {
  const provider = new YjsProvider({ doc, baseUrl: server.url + "/v1/yjs/demo", docId: "notes" })
  await new Promise((done, failed) => {
    provider.on("synced", (synced) => synced && done())
    provider.on("error", failed)
  })
  return provider
}
const pause = (ms) => new Promise((done) => setTimeout(done, ms))

let server = await start()
const writer = new Y.Doc()
const first = await open(server, writer)
for (let i = 0; i < 40; i++) {
  writer.getText("t").insert(writer.getText("t").length, `line ${i} of the notes\n`)
  await pause(30)
}
await pause(2000)
await first.destroy()
await server.stop()

// A new server has only what the gateway holds.
server = await start()
const reader = new Y.Doc()
const second = await open(server, reader)
console.log(reader.getText("t").toString() === writer.getText("t").toString() ? "same" : "DIFFERENT")
await second.destroy()
await server.stop()
process.exit(0)
```

## TanStack AI resumable streams

<!-- tool: tanstack-ai -->

`@tanstack/ai-durable-stream` calls `/streams/{name}`, and the gateway serves `/v1/stream/{name}`:
give it a `fetch` that rewrites the path.

```console
npm install @tanstack/ai@1.15.0 @tanstack/ai-durable-stream@1.1.1
```

```sh
node app.mjs
```

```js app.mjs
import { toServerSentEventsResponse } from "@tanstack/ai"
import { durableStream } from "@tanstack/ai-durable-stream"

const options = {
  server: process.env.LEADER0_URL,
  headers: { Authorization: "Bearer " + process.env.LEADER0_KEY },
  fetch: (url, init) => fetch(String(url).replace("/streams/", "/v1/stream/"), init),
}

// The model's answer, as `chat()` streams it.
async function* answer() {
  const at = { runId: "run-1", threadId: "t", timestamp: Date.now() }
  yield { type: "RUN_STARTED", ...at }
  for (const delta of ["Paris ", "is the capital ", "of France."])
    yield { type: "TEXT_MESSAGE_CONTENT", messageId: "m", delta, ...at }
  yield { type: "RUN_FINISHED", finishReason: "stop", ...at }
}

const post = new Request("http://app/chat", { method: "POST", headers: { "X-Run-Id": "run-1" } })
const response = toServerSentEventsResponse(answer(), {
  durability: { adapter: durableStream(post, options) },
})
const sent = await response.text()

// A client that dropped after the second event asks for the rest.
const offset = [...sent.matchAll(/^id: (.*)$/gm)][1][1]
const get = new Request("http://app/chat?runId=run-1&offset=" + encodeURIComponent(offset))
let text = ""
for await (const { chunk } of durableStream(get, options).read(offset)) text += chunk.delta ?? ""
console.log("resumed:", text)
```

## The protocol's conformance suite

<!-- tool: durable-conformance -->

[`@durable-streams/server-conformance-tests`](https://www.npmjs.com/package/@durable-streams/server-conformance-tests)
passes against the gateway but for nine tests of one difference: a fork here is a copy, so a
deleted source is gone rather than kept (soft-deleted) for its forks. Its skipped tests are of
subscriptions (`__ds`), which the gateway does not serve. The suite takes no token, so a proxy
adds it. npm 10 needs `--legacy-peer-deps` to install it:

```console
npm install --legacy-peer-deps @durable-streams/server-conformance-tests@0.3.7 vitest@4.1.12
```

```sh
node proxy.mjs > port &
while [ ! -s port ]; do sleep 0.1; done
PROXY="http://127.0.0.1:$(cat port)" npx vitest run --testTimeout=30000 --reporter=json --outputFile=report.json || true
kill $!
```

```js proxy.mjs
import http from "node:http"

const gateway = new URL(process.env.LEADER0_URL)
const proxy = http.createServer((req, res) => {
  const headers = { ...req.headers, host: gateway.host, authorization: "Bearer " + process.env.LEADER0_KEY }
  const options = { host: gateway.hostname, port: gateway.port, path: req.url, method: req.method, headers }
  const out = http.request(options, (got) => {
    res.writeHead(got.statusCode, got.headers)
    got.pipe(res)
  })
  out.on("error", () => res.destroy())
  res.on("close", () => out.destroy())
  req.pipe(out)
})
proxy.listen(0, "127.0.0.1", () => console.log(proxy.address().port))
```

```js conformance.test.mjs
import { runConformanceTests } from "@durable-streams/server-conformance-tests"

runConformanceTests({ baseUrl: process.env.PROXY })
```
