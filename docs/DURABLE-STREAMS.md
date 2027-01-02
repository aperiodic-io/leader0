# Durable Streams, and a stream as state

The gateway serves the [Durable Streams protocol](https://github.com/durable-streams/durable-streams/blob/main/PROTOCOL.md)
(v1.0, draft) at `/v1/stream/<name>`, so its clients work against Leader0: `PUT` creates a stream,
`POST` appends (several JSON messages in one request, stored all or none), `GET` reads from an
offset or follows live, and `HEAD` and `DELETE` do what they say. The name is under the token's
first prefix. The subscription APIs (`__ds`) are not served.

This page is about what Leader0 adds, for a program that keeps its state in a stream (a session, a
thread, a run) and may be started twice. A client that does not ask for these sees the protocol
as it is.

| To | Send | Answered with |
|---|---|---|
| Append only if the stream still ends where you read its end | `Stream-Expected-Offset: <offset>` on `POST` | `409` and `Stream-Next-Offset`, where it ends now, if it does not |
| Read from a message by its number, the first being 0 | `GET ?message=<n>` | `Stream-Message`: the first message's number |
| Read the last so many messages | `GET ?last=<n>` | `Stream-Message`: the first message's number |
| Learn how many messages there are | `HEAD` | `Stream-Messages` |

The blocks below run as printed against `leader0-gateway-community dev`
([quickstart](QUICKSTART.md#on-your-machine)), in one shell.

## Append where you read the end

Create a stream of JSON messages. Its answer says where the stream ends:

```sh
ds() { curl -sS -H "Authorization: Bearer $LEADER0_KEY" -H "Content-Type: application/json" "$@"; }
thread="$LEADER0_URL/v1/stream/thread-1"
end() { tr -d '\r' | sed -n 's/^stream-next-offset: //p'; }

start=$(ds -i -X PUT "$thread" | end)
echo "$start"
```

```text
00000000000000000001
```

Two runners read that end. The first appends there. The second is refused, and told where the
stream ends now:

```sh
ds -o /dev/null -w '%{http_code}\n' -H "Stream-Expected-Offset: $start" -d '["plan", "search"]' "$thread"
ds -w '\n%{http_code}\n' -H "Stream-Expected-Offset: $start" -d '["another plan"]' "$thread"
```

```text
204
{"code":"conflict","error":"the stream does not end at 00000000000000000001"}
409
```

Whichever gateway each runner asks, one append at an offset succeeds. A runner that is refused
reads what it missed, then decides again.

- **Take the offset from an answer that says `Stream-Up-To-Date: true`**, or from your own last
  append. An offset is the stream's to give: do not make one.
- **Send a producer's headers too** (`Producer-Id`, `Producer-Epoch`, `Producer-Seq`) if you send an
  append again when its answer is lost. The retry is judged by them first: `204` if it was stored,
  though the stream no longer ends where it expected.
- A `409` with `Stream-Closed` is a closed stream's, and one with `Producer-Expected-Seq` a gap in a
  producer's batches.
- A writer that leaves the header out is accepted, as the protocol says.
- **Upgrade every gateway first.** One of a release before 0.10 does not know the header, and stores
  the append wherever the stream ends.
- A stream deleted and created again starts its offsets again: an append that expects one of the
  old stream's is stored if the new one ends there. To be refused then, send each append as the
  next batch of the producer of the last batch you read (`Producer-Id`, `Producer-Epoch: 0`,
  `Producer-Seq` one past its): the new stream knows none of the old one's producers, and refuses
  one past seq 0 with `400`. A batch stored before (the copy of one whose answer was lost) is
  `204`, not `200`: read on, as after a `409`. Writers that take turns this way share the producer, and each keeps
  its id and seq in the messages it writes, for the next to read. The checkpoint savers
  ([LANGGRAPH.md](LANGGRAPH.md)) do this.

## Read by message number

Offsets sort as the stream does and are what the protocol resumes from, but they also count events
of the door's own. A message's number counts messages alone:

```sh
ds "$thread?message=1"; echo
ds "$thread?last=1"; echo
ds -I "$thread" | tr -d '\r' | grep stream-messages
```

```text
["search"]
["search"]
stream-messages: 2
```

Both take `live=long-poll` and `live=sse`, as `offset` does. An answer holds about 1 MiB of messages:
read on from its `Stream-Next-Offset` until it says `Stream-Up-To-Date`. A number past the end is
refused with `400`; the number of the next message is the end, and reads nothing.

A `HEAD`, and a number past the end, are answered from what the gateway asked knows of the stream,
which may be behind for a moment what another gateway stored.

## What it costs

- One request, and so one batch, is at most about 3.75 MiB.
- A gateway holds the streams it serves. The first request for one, after a restart or when
  another gateway served it, takes it over: the gateway reads the stream from its last
  checkpoint, which it writes with an append about every MiB, not from its start. (A
  checkpoint needs room beside an append: a stream whose appends are all near the most a request
  holds has none.) A producer that retries a batch older than its last 1,024, or a read by
  number from before the stream's last 1,024 batches, reads the whole stream once a takeover, and
  the stream's other requests wait for it.
- **Retention keeps a stream from its last checkpoint on**, however old: a stream that is written
  no more keeps its end, a MiB or a few. Delete it, or give it a `Stream-TTL`. What was before is
  answered `410`, by offset or by number, and so is the retry of a batch from then. Offset `-1`
  reads from what is kept. A stream trimmed before it had a checkpoint, or whole,
  is `410` to every request (not `404`, which is a stream never written: a reader that took it
  for new would start from nothing) but a `PUT`, which is `409`; a `DELETE` lets its name begin
  again.
- Two gateways that write one stream take it over from each other at every append. Each answer is
  right, but slower: send a stream's requests to one gateway where you can.
