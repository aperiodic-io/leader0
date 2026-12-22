# A stream's digest, and how to check one

> **Not in this repository yet:** the HTTP door's gateway, which answers digests, and the
> `leader0` command.

`GET /v1/streams/{stream}/digest` answers with a digest of what the stream holds:

```json
{"digest": "99f7…", "logs": [{"writer": "w0", "epoch": 2, "events": 1, "head": "02ae…"}], "cursor": "…"}
```

`cursor` is the position after the events it covers. One request reads at most 256 MiB of
stored batches, so the digest of a stream longer than that, or of one written faster than it
is read, covers a prefix of it: what it covers still verifies, and `cursor` says where it
ends. While it reads, a digest holds a place among the token's and the door's tails: with
none free the door answers 503. Save the answer. Later,
`leader0 verify <stream> --digest file.json` reads the stream's events itself, recomputes the
chains, and passes if each writer log still starts with the events the digest covers. It
trusts nothing the service says of them: the rule below is all it uses.

## The rule

Numbers are unsigned 64-bit big-endian. `|` is concatenation. Hashes are SHA-256, written
as 64 lowercase hex digits.

- A writer log (`writer`, `epoch`) is a chain over its events in sequence order:
  - the start is `h0 = SHA-256("leader0-chain-v1")`;
  - each event is a step `h' = SHA-256(h | seq | len(payload) | payload)`;
  - `head` is the chain after its first `events` events.
- The digest is
  `SHA-256("leader0-digest-v1" | each log: len(writer) | writer | epoch | events | head)`,
  the logs sorted by the bytes of `writer`, then by `epoch`.

A log is a chain of its own, so a digest is the same however a reader interleaves the logs,
and appends change no log's first `events` events: a digest stays valid as the stream grows.
What it does not survive is retention: a log whose first events were trimmed no longer starts
with them.

## Test vector

Two logs: `w1` epoch 1, events `(seq 0, "hello")` and `(seq 1, "world")`; `w0` epoch 2, one
event `(seq 7, "")`.

| | SHA-256 |
|---|---|
| `h0` | `68feca8957f9f664b2152b3c711328bd96c5cf27299c2a2b49b2280eee39ebdd` |
| `w0`, epoch 2, 1 event | `02ae916ec00d5927134dc4143010da964a22ffbe4693acdd2d3c160daf62615c` |
| `w1`, epoch 1, 2 events | `9dc4b7f9efe1d50096ffc2e282106f80cdc2e8301a5e7ee3cf1f1e273d234485` |
| digest | `99f7a4076ad9c4e00abaecb907604173e864a0ffdc7eea62463915a701a38643` |
| digest of no logs | `1f99467980ec7685e52c8453a5a85e4dc9047702f601d63a1ec0cc2736082e9b` |

The same in Python, to check a digest in another language:

```python
import hashlib, struct
u = lambda n: struct.pack(">Q", n)
H = lambda b: hashlib.sha256(b).digest()

def head(events):  # [(seq, payload bytes)] in sequence order
    h = H(b"leader0-chain-v1")
    for seq, p in events:
        h = H(h + u(seq) + u(len(p)) + p)
    return h

def digest(logs):  # [(writer bytes, epoch, events, head)]
    return H(b"leader0-digest-v1" + b"".join(
        u(len(w)) + w + u(e) + u(n) + h for w, e, n, h in sorted(logs))).hex()

w1, w0 = head([(0, b"hello"), (1, b"world")]), head([(7, b"")])
assert digest([(b"w1", 1, 2, w1), (b"w0", 2, 1, w0)]) == \
    "99f7a4076ad9c4e00abaecb907604173e864a0ffdc7eea62463915a701a38643"
```
