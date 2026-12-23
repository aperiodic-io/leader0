# The model providers' proxy: an LLM flight recorder

The [HTTP door](QUICKSTART.md) forwards a model call to its provider, streams the answer back as
it comes, and records the request and the answer in a stream. The recording is a session like any
other: read it, tail it, export it, or replay it in a test with no provider.

## The demo

Every turn of a Claude Code session, recorded in the stream `dev/claude-1`. Start the door
([quickstart](QUICKSTART.md#on-your-machine)) and export the two variables it prints, then:

```bash
export ANTHROPIC_BASE_URL=$LEADER0_URL/v1/proxy/anthropic
export ANTHROPIC_CUSTOM_HEADERS="Leader0-Key: $LEADER0_KEY"$'\n'"Leader0-Session: dev/claude-1"
claude
```

Then read it back with `leader0 read dev/claude-1`, or tail it as it is written with
`leader0 tail dev/claude-1`.

An OpenAI client the same way: `OPENAI_BASE_URL=$LEADER0_URL/v1/proxy/openai/v1`, with the same
two headers.

## A call

`/v1/proxy/{upstream}/{path}` goes to `{base}/{path}`, with its query, where `base` is the
upstream's in the gateway's config:

```json
"proxy_upstreams": {"anthropic": "https://api.anthropic.com", "openai": "https://api.openai.com"}
```

These two are the default. A base is an `http` or `https` URL with a host, and no query,
fragment or credentials: the gateway refuses to start with one that is not. A call reaches
nothing above its base's path: a path that the URL parser would resolve above it (`..`,
`%2e%2e`, `\`), or with a `.` or `..` segment once decoded (`..%5c..`), is answered 400 and
neither sent nor recorded.

The request's headers go to the provider as they are
(`Authorization`, `x-api-key`, `anthropic-version`, `anthropic-beta`, `OpenAI-Organization`,
`OpenAI-Project`, ...), except:

- the hop-by-hop headers and those `Connection` names;
- `Host` and `Content-Length`, which are the next hop's;
- `Accept-Encoding`, so that the answer comes uncompressed and the recording can read it;
- Leader0's own headers:

| Header | Says |
|---|---|
| `Leader0-Key` | The door's token (`Authorization` is the provider's) |
| `Leader0-Session` | The stream the call is recorded in (not under `<prefix>/agents/`: names there are agents' raw streams, which store a recording uncompressed) |
| `Leader0-Replay` | Answer from the recording in this stream instead (below) |

A call's body says its length (`Content-Length`, else 411) and is at most 32 MiB (413), and
it holds the door's room for requests while it is read, as an append's does.

The answer's headers come back the same way, but for `Set-Cookie` and the `Access-Control-*`
headers, which would be the gateway's origin's (the gateway says its own CORS), and its bytes
as they come, flushed chunk by chunk. A client that goes away mid-answer, or reads nothing for `body_timeout_ms`, stops
neither the read from the provider nor the recording, so the session holds the answer whole.
A client left behind that way is never told the answer ended: its connection is cut once it
reads again, with no last chunk. One that takes nothing for `write_timeout_ms` is dropped.

## The recording

A JSON event each, all with the call's `call` id (an agent's calls may overlap):

| `type` | Holds | Appended |
|---|---|---|
| `request` | `upstream`, `method`, `path`, `body` | Before the call goes, through the session's writer: the context an agent sends with every call is stored once |
| `response` | `status`, `headers`: `request-id`, `x-request-id`, `retry-after`, `content-type`, the rate limits (`anthropic-ratelimit-*`, `x-ratelimit-*`) | Once the answer's head is back |
| `body` | `text`: the answer's bytes, whole server-sent events | As they come; what came while an append was on its way goes in one event |
| `end` | `done`: the answer ended as the provider ends one (Anthropic's `message_stop`, OpenAI's `[DONE]`, or the end of a body that is no event stream); `error` if the provider could not be reached | When the answer ends |

`path` holds the call's query, but not a key given in it: the value of a parameter whose name
says it is one (`key`, `api_key`, `access_token`, `client_secret`, `password`, `sig`,
`X-Amz-Signature`, ..., in any spelling) is recorded as `REDACTED`, up to the next `&`. A page's
token (`pageToken`, `nextToken`) is recorded. The provider is sent the call as it came. A replay's
call is compared the same way, so it may be made with another key. It goes by the name: a key in a
parameter of another name is recorded, as is one the provider's answer repeats. A recording made by
a release before 0.10.0 still holds such a key in its stream, and an export of it as calls does too.

The client's answer ends (its last chunk, or for HTTP/1.0 its connection's close) only once the
recording has: a session exported right after a call holds the call's `end`. It waits
`body_timeout_ms` at most: with appends slower than that, the answer ends and the recording goes
on. Two kinds of client may export before `end` is there: one that stops at a stream's last
event (`message_stop`, `[DONE]`) rather than at the answer's end, and one whose answer has no
body (204, 304, an answer to `HEAD`), which ends with its head.

A body that is not UTF-8 is `body_base64` (`text_base64`). A gateway killed mid-answer keeps
what was acknowledged: the request, and the events appended before it went. The bytes waiting
to be recorded hold the door's room for requests (`inflight_bytes`): past it, the provider is
read no faster than they are stored.

## Export for evals

`leader0 export dev/claude-1 --format calls` (the door's `/export?format=calls`) prints a
recording as JSON Lines, a row a call: `call`, `upstream`, `path`, `request` (the provider's
request as sent: `model`, `messages`, `system`), `status`, `answer` (the assistant's text,
from the answer's deltas or its body) and `done`. Tool calls' deltas are not in `answer` yet.

## Replay

With `Leader0-Replay: <stream>`, the n-th call is answered with the n-th call recorded in the
stream, its status, its kept headers and its bytes, and nothing goes to the provider. The
gateway reads the stream only as far as that call's end, holding a page and that answer.

| Refused | When |
|---|---|
| 409 `replay_mismatch` | The call's upstream, method, path or body is not the recorded one (with the recorded request), or the stream records no n-th call |
| 409 `replay_incomplete` | The recorded answer did not end as the provider ends one (`end` with `done`) |
| 502 | The recorded answer is over 64 MiB, or its head cannot be answered with |

Calls are counted by the replay's `Leader0-Session` (a new name starts at the first call),
else by the stream replayed, since the gateway started. The gateway keeps `open_streams` such
counts for a token; past them the least recently used is forgotten (and starts again at the first
call, which the request check then refuses). A replay of calls made at once counts them as they
arrive.

## Time travel

With `Leader0-Replay-Until: <n>` beside `Leader0-Replay` and `Leader0-Session`, the first `n`
calls are answered from the recording and copied into the session, and every call after
them goes to the provider live and is recorded there too. The session is then a whole
recording of its own: the run up to call `n` as it was, and the rest as it went this time.
Replaying it needs no provider.

- **Where a run stands is the session's**: the number of calls it copied, read each call under
  the session's own lock. A gateway started again mid-run, or another gateway, goes on from
  it, and calls sent at once take their places one at a time. The door keeps where each
  session stands (`open_streams` of them), so a call reads only what came since. A call that
  waits for its session longer than `body_timeout_ms` is answered 503, to send again.
- **A call is copied to its end** by a task that holds the session's lock: a client that gives
  up mid-copy and sends the call again finds the copy, not a second one.
- **A copied call is one event** (`call`: its request, its head, its answer, `done`), so the
  session holds it whole or not at all. The same call sent again (a model client retrying
  after an error) is answered from its copy and not copied twice.
- **A second run into a session that holds the first** is refused (409 `replay_mismatch`):
  past `until`, a call the session already copied is not recorded live after it. A new run
  records into a new session.
- **An `n` past the recording's last call** goes live at its end.
- A copied call is at most one event (`MAX_EVENT`, 64 MiB): a larger one is refused (413).
- `Leader0-Replay-Until` without `Leader0-Session` or `Leader0-Replay`, or not a number, is 400.

A recording is written by the door's writer, not by an owner, so it is not forked with
`/fork` (forks are of [owned streams](FORKS.md)): the calls are copied through the session's
writer instead. One limit: a call a recording holds twice in a row, sent again after the first
copy's answer was lost, is taken for the second (the two cannot be told apart).

Plain replays (no `Leader0-Replay-Until`) still count in the gateway: a gateway started again
mid-replay counts from the first call again, and the request check refuses the call (409).

## Cassettes in the SDKs

`Leader0.cassette` (TypeScript, Python) gives the base URL and the headers for a model client:

| Options | Does |
|---|---|
| `record` | Records every call in that session |
| `replay` | Answers from that recording, counted from the first call for each cassette (a session name of its own, `<replay>.replay-<random>`) |
| `replay`, `until`, `record` | Time travel, as above |

`upstream` is `anthropic` by default; for `openai` the base URL ends in `/v1`, as OpenAI's SDKs
expect. A call the recording does not hold, or holds otherwise, is answered 409 and the model
client throws: a test that strays from its cassette fails loudly. Not checked: calls the
recording holds that a test never makes.
