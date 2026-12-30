"""Client of a Leader0 service's HTTP door (the gateway's HTTP API). Only the
standard library; Python 3.10+; blocking. A writer that encodes (`Leader0.writer`) loads the codec's
shared library through ctypes (`leader0_client.extents`).

    from leader0_client.gateway import Leader0

    leader0 = Leader0("https://leader0.example", key)
    leader0.append("acme/session-1", '{"role": "user", "content": "hello"}')
    for page in leader0.tail("acme/session-1"):
        for event in page.events:
            print(event.body)
"""

from __future__ import annotations

import base64
import http.client
import json
import logging
import re
import select
import socket
import ssl
import threading
import time
import uuid
import weakref
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from typing import Any, TypeVar, cast
from urllib.parse import quote, urlencode, urlsplit

__all__ = [
    "Deleted",
    "Event",
    "Fenced",
    "Forbidden",
    "ForkRefused",
    "Journal",
    "Leader0",
    "Leader0Error",
    "Mailbox",
    "Message",
    "Owner",
    "Page",
    "QuotaExceeded",
    "RateLimited",
    "Reclaim",
    "Requester",
    "SeqMismatch",
    "Unauthorized",
    "Writer",
    "control_event",
    "inbox",
    "session",
]


def control_event(body: bytes | str) -> dict[str, Any] | None:
    """The control event an owned stream's event is: `{"type": "checkpoint", "state"}`,
    `{"type": "handoff", "from", "to", "note"}` or
    `{"type": "fork", "from", "at"}`; None for any other event."""
    try:
        v = json.loads(body)
    except (ValueError, UnicodeDecodeError):
        return None
    if not isinstance(v, dict):
        return None

    def has(k: str, t: type) -> bool:
        return isinstance(v.get(k), t) and not isinstance(v.get(k), bool) and (t is not int or v[k] >= 0)

    kind = v.get("type")
    if kind == "checkpoint" and "state" in v:
        return {"type": kind, "state": v["state"]}
    if kind == "handoff" and has("from", int) and has("to", str) and has("note", str):
        return {"type": kind, "from": v["from"], "to": v["to"], "note": v["note"]}
    if kind == "fork" and has("from", str) and has("at", int):
        return {"type": kind, "from": v["from"], "at": v["at"]}
    return None


class Leader0Error(Exception):
    """The service refused a request, or answered with an error: its status, what it said,
    and its machine-readable `code` (e.g. "forbidden", "conflict"; None from a door that
    sends none)."""

    def __init__(self, status: int, message: str, code: str | None = None):
        super().__init__(message)
        self.status = status
        self.code = code
        # the answer's headers (none: made here)
        self.headers = http.client.HTTPMessage()


class Unauthorized(Leader0Error):
    """401: the key is not one the service takes (unknown or revoked)."""


class Forbidden(Leader0Error):
    """403: the stream is outside the key's prefix, or the key may not do this."""


class RateLimited(Leader0Error):
    """429: over the append rate, still after the retries."""


class QuotaExceeded(Leader0Error):
    """507: at the quota of stored bytes: delete streams."""


class Fenced(Leader0Error):
    """409 `fenced`: a newer claim (`epoch`) took the stream over; this owner's appends are
    refused for good."""


class Reclaim(Leader0Error):
    """409 `reclaim`: the gateway holds no owner of this claim's epoch (it restarted, or this
    is another gateway): nothing was stored. Claim again to go on, knowing that a claim
    fences whoever claimed since."""


class SeqMismatch(Leader0Error):
    """409 `seq_mismatch`: the stream's next sequence number (`next_seq`) is not the one the
    append expected: nothing was stored."""


class Deleted(Leader0Error):
    """404 `deleted`: the stream was deleted below `deleted_below` (an epoch)."""


class ForkRefused(Leader0Error):
    """409 refusing a fork (`code`): `not_owned` (the stream forked is not owned), `beyond_end`
    (past its end: it has `len` events), `conflict` (the stream forked to is a fork of it at
    another point), `exists` (the stream forked to is no fork of it). Nothing was taken over."""


_FORK_REFUSED = ("not_owned", "beyond_end", "conflict", "exists")
_TYPED = {401: Unauthorized, 403: Forbidden, 429: RateLimited, 507: QuotaExceeded}
# (a status with several codes: the code says which)
_CODED = {"fenced": Fenced, "reclaim": Reclaim, "seq_mismatch": SeqMismatch, "deleted": Deleted}
# (no answer at all, or one that is not the service's last word)
_NO_ANSWER = (OSError, http.client.HTTPException)


class _Expired(Exception):
    """A request's deadline passed while it was being sent again (`Leader0._ask`): the cause is
    the last try's failure."""


def _permanent(e: Exception) -> bool:
    """What a tail cannot outlast by trying again: a certificate it does not trust, or no
    such host (a resolver that is down for now, EAI_AGAIN, is the connection's)."""
    return isinstance(e, ssl.SSLCertVerificationError) or (
        isinstance(e, socket.gaierror) and e.errno != socket.EAI_AGAIN
    )


@dataclass(frozen=True)
class Event:
    """An event as it was appended, and where it is stored."""

    writer: str
    epoch: int
    seq: int
    time_us: int  # when the service took it, microseconds since 1970
    body: bytes


@dataclass(frozen=True)
class Page:
    """Events, and the position after them: opaque, good for `read` and `tail`."""

    events: list[Event]
    cursor: str


def _page(p: dict[str, Any]) -> Page:
    def event(e: dict[str, Any]) -> Event:
        body = e["text"].encode() if "text" in e else base64.b64decode(e["base64"])
        return Event(e["writer"], e["epoch"], e["seq"], e["time_us"], body)

    return Page([event(e) for e in p["events"]], p["cursor"])


# The most a tail's message holds: a page of the largest event the door takes (64 MiB), base64.
_MAX_MESSAGE = 128 << 20


def _sse(res: Any) -> Iterator[dict[bytes, bytes]]:
    """An event stream's messages, as the SSE spec reads them: lines end in CRLF, LF or CR, a
    field's colon may have a space after it, data lines are joined with LF, a line that starts
    with a colon is a comment. Each message's fields; a message cut by its connection's end is
    none. Over `_MAX_MESSAGE`: `ValueError`."""
    line: list[bytes] = []  # (the line so far)
    message: dict[bytes, bytes] = {}
    data: list[bytes] = []
    held, after_cr = 0, False
    for chunk in iter(lambda: res.read1(1 << 16), b""):
        if after_cr and chunk.startswith(b"\n"):  # (a CRLF cut between two reads)
            chunk = chunk[1:]
        after_cr = chunk.endswith(b"\r")
        *ended, rest = re.split(rb"\r\n|\r|\n", chunk)
        held += len(chunk)
        if held > _MAX_MESSAGE:
            raise ValueError(f"a tail's message over {_MAX_MESSAGE} bytes")
        for part in ended:
            line.append(part)
            whole, line = b"".join(line), []
            if not whole:
                if data:
                    message[b"data"] = b"\n".join(data)
                if message:
                    yield message
                held, message, data = 0, {}, []
            elif not whole.startswith(b":"):
                name, _, value = whole.partition(b":")
                value = value[1:] if value.startswith(b" ") else value
                if name == b"data":
                    data.append(value)
                else:
                    message[name] = value
        line.append(rest)


def _path(stream: str) -> str:
    # (`/` stays: a name is a path under its prefix. A `.` or `..` segment is refused: a proxy,
    # and the other clients' platforms, resolve it, and the request would reach another
    # stream than the one named)
    if any(part in (".", "..") for part in stream.split("/")):
        raise ValueError(f'a stream name with a "." or ".." segment: {stream}')
    return "/v1/streams/" + quote(stream, safe="/")


def _query(**params: object) -> str:
    return urlencode({k: v for k, v in params.items() if v is not None})


def inbox(prefix: str, id: str) -> str:
    """Agent `id`'s mailbox stream (the Rust SDK's `agent::inbox`)."""
    return f"{prefix}/agents/{id}/inbox"


def session(prefix: str, id: str) -> tuple[str, str]:
    """Session `id`'s input and output streams (`agent::session`)."""
    return f"{prefix}/agents/sessions/{id}/in", f"{prefix}/agents/sessions/{id}/out"


@dataclass
class Message:
    """A request or a reply, the Rust SDK's `agent::Message`: its correlation id, the stream
    its reply goes to ("": none), its body (a `str` is sent as UTF-8)."""

    id: str
    reply_to: str = ""
    body: bytes | str = b""

    def encode(self) -> bytes:
        """The event's bytes, `Message::encode`'s: the head `[id, reply_to]` as compact JSON
        (the escapes serde_json makes), a newline, the body."""
        head = json.dumps([self.id, self.reply_to], separators=(",", ":"), ensure_ascii=False)
        body = self.body.encode() if isinstance(self.body, str) else self.body
        return head.encode() + b"\n" + body

    @staticmethod
    def decode(payload: bytes) -> Message:
        """The message an event holds; `ValueError` if it holds none."""
        head, newline, body = payload.partition(b"\n")
        try:
            h = json.loads(head.decode()) if newline else None
        except ValueError:
            h = None
        if not (isinstance(h, list) and len(h) == 2 and all(isinstance(x, str) for x in h)):
            raise ValueError("not an agent message")
        return Message(h[0], h[1], body)

    def reply(self, body: bytes | str) -> Message:
        """The reply to this request: its id, for its `reply_to` stream."""
        return Message(self.id, "", body)


def _messages(page: Page, stream: str) -> list[Message]:
    """The messages of a page: an event that holds none is passed over, with a warning (an
    inbox takes any writer's events: one is never taken for a message, nor stops its reader)."""
    out = []
    for e in page.events:
        try:
            out.append(Message.decode(e.body))
        except ValueError:
            logging.getLogger("leader0").warning("passed over %s seq %s: not an agent message", stream, e.seq)
    return out


def _agent_stream(stream: str) -> bool:
    """Whether `stream` is an agent convention's (`<prefix>/agents/...`): the HTTP door writes
    and reads those raw, as the Rust SDK's producers do."""
    return re.match(r"[^/]+/agents/.", stream) is not None


def _readable(sock: socket.socket) -> bool:
    """Whether bytes or the end wait on `sock`, without waiting: poll, as select.select
    refuses a socket numbered 1024 or more (Windows has no poll, and no such limit)."""
    if not hasattr(select, "poll"):
        return bool(select.select([sock], [], [], 0)[0])
    p = select.poll()
    p.register(sock, select.POLLIN)
    return bool(p.poll(0))


class _Kept:
    """A thread's kept connection, held in its thread-local: when the thread ends its locals
    go, and with them this holder, whose finalizer closes the connection."""

    __slots__ = ("__weakref__", "box")

    def __init__(self, conns: set[http.client.HTTPConnection], lock: threading.Lock) -> None:
        self.box: list[http.client.HTTPConnection | None] = [None]
        weakref.finalize(self, _drop, self.box, conns, lock)


def _drop(box: list[Any], conns: set[Any], lock: threading.Lock) -> None:
    with lock:
        conns.discard(box[0])
    if box[0] is not None:
        box[0].close()


def _close(conns: set[http.client.HTTPConnection], lock: threading.Lock) -> None:
    with lock:
        gone = list(conns)
        conns.clear()
    for conn in gone:
        conn.close()


class Leader0:
    """`url`: the service's. `key`: your key. `retries`: how often a request that is safe
    to send again is, each wait twice the last from `backoff` seconds. `timeout`: seconds a
    request waits for its answer. `idle`: a tail that hears nothing this long is dead (the
    door says "nothing new" every 15 s). `ssl_context`: the `ssl.SSLContext` an https door's
    certificate is checked with (a CA of your own: that, or `SSL_CERT_FILE`). Each thread's
    requests share a connection kept open between them; `close()`, or leaving a `with`, closes
    them."""

    def __init__(
        self,
        url: str,
        key: str,
        *,
        retries: int = 5,
        backoff: float = 0.2,
        timeout: float = 60.0,
        idle: float = 45.0,
        ssl_context: ssl.SSLContext | None = None,
    ):
        u = urlsplit(url)
        # (the key goes in every request's header: a scheme that is not exactly http or https,
        # or no host, is refused before any connection, not sent in the clear)
        if u.scheme not in ("http", "https") or not u.hostname:
            raise ValueError(f"not an http:// or https:// url with a host: {url!r}")
        self._tls, self._host, self._base = u.scheme == "https", u.netloc, u.path.rstrip("/")
        # (a key read from a file ends in a newline; http.client's error for a header it
        # will not send holds the header, so a bad key is refused here, unnamed)
        key = key.strip()
        if any(c.isspace() or ord(c) < 32 or ord(c) == 127 for c in key):
            raise ValueError("the key holds whitespace or a control character")
        self._headers = {"Authorization": f"Bearer {key}"}
        self._retries, self._backoff, self._timeout, self._idle = retries, backoff, timeout, idle
        self._ssl, self._local, self._conns_lock = ssl_context, threading.local(), threading.Lock()
        self._conns: set[http.client.HTTPConnection] = set()
        # (a client dropped unclosed closes them too, rather than leave them to warn)
        weakref.finalize(self, _close, self._conns, self._conns_lock)

    def __enter__(self) -> Leader0:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def close(self) -> None:
        """Closes the connections kept open between requests (a tail closes its own)."""
        _close(self._conns, self._conns_lock)

    def cassette(
        self,
        upstream: str = "anthropic",
        record: str | None = None,
        replay: str | None = None,
        until: int | None = None,
    ) -> dict[str, Any]:
        """A cassette for an agent's model client: the proxy's `base_url` for
        `upstream` and the `headers` to send with every call, for `Anthropic(base_url=...,
        default_headers=...)` or OpenAI's alike. `record`: the session the calls are recorded
        in. `replay`: the recording that answers them, counted from the first call for each
        cassette; a call the recording does not hold is refused (409). `until` with `replay`
        and `record`: time travel, the first `until` calls from the recording and the rest
        live, all recorded in `record`."""
        if until is not None and (replay is None or record is None):
            raise ValueError("until goes with replay, and records the rest in record")
        if record is None and replay is None:
            raise ValueError("record, replay or both")
        # (a path segment of the proxy's URL, which gets the key: "../streams/x" is another door)
        if not re.fullmatch(r"[A-Za-z0-9_~-][A-Za-z0-9_.~-]*", upstream):
            raise ValueError(f"not an upstream's name: {upstream!r}")
        headers = {"Leader0-Key": self._headers["Authorization"].removeprefix("Bearer ")}
        if replay is not None:
            headers["Leader0-Replay"] = replay
        headers["Leader0-Session"] = record or f"{replay}.replay-{uuid.uuid4().hex[:8]}"
        if until is not None:
            headers["Leader0-Replay-Until"] = str(until)
        # (OpenAI's SDKs take a base URL with its /v1; Anthropic's add it to each path)
        scheme = "https" if self._tls else "http"
        base_url = f"{scheme}://{self._host}{self._base}/v1/proxy/{upstream}"
        return {"base_url": base_url + ("/v1" if upstream == "openai" else ""), "headers": headers}

    def _connect(self, timeout: float) -> http.client.HTTPConnection:
        if self._tls:
            return http.client.HTTPSConnection(self._host, timeout=timeout, context=self._ssl)
        return http.client.HTTPConnection(self._host, timeout=timeout)

    def _send(
        self,
        method: str,
        path: str,
        body: bytes | None,
        timeout: float,
        headers: dict[str, str] | None = None,
        conn: http.client.HTTPConnection | None = None,
    ) -> tuple[http.client.HTTPConnection, http.client.HTTPResponse]:
        """A request on `conn`, else on a connection of its own: (the connection, its answer)."""
        conn = conn or self._connect(timeout)
        try:
            conn.request(method, self._base + path, body, {**self._headers, **(headers or {})})
            return conn, conn.getresponse()
        except BaseException:
            conn.close()
            raise

    @staticmethod
    def _refusal(res: http.client.HTTPResponse) -> Leader0Error:
        try:
            body = json.loads(res.read())
            said, code = body["error"], body.get("code")
        except (ValueError, KeyError, TypeError, AttributeError):
            body, said, code = {}, f"HTTP {res.status}", None
        e: Leader0Error = _CODED.get(code, _TYPED.get(res.status, Leader0Error))(res.status, said, code)
        e.headers = res.headers
        for field in ("epoch", "next_seq", "deleted_below", "len"):
            if field in body:
                setattr(e, field, body[field])
        return e

    def _ask(
        self,
        method: str,
        path: str,
        body: bytes | None,
        again: Callable[[int], bool],
        headers: dict[str, str] | None = None,
        timeout: float | None = None,
        deadline: float | None = None,
        take: Callable[[http.client.HTTPResponse], dict[str, Any]] = lambda res: json.loads(res.read()),
    ) -> dict[str, Any]:
        """One request, sent again while `again(status)` says its answer allows it (status 0:
        no answer at all). What `take` makes of the answer (its JSON; `ValueError`: cut on its
        way), or the error its status is. `timeout`: seconds
        each try waits, in place of the client's. `deadline`
        (`time.monotonic()`): no try waits past it, nor a wait between tries, and none starts
        after it: `_Expired` then, from the last failure."""
        failure: Exception
        for tries in range(self._retries + 1):
            last = tries == self._retries
            each = timeout or self._timeout
            if deadline is not None:
                each = min(each, max(deadline - time.monotonic(), 0.001))
            try:
                # (this try's timeout, on the kept connection: an idle wait polls on it)
                conn = self._kept()
                conn.timeout = each
                if conn.sock is not None:
                    conn.sock.settimeout(each)
                conn, res = self._send(method, path, body, each, headers, conn)
                try:
                    if 200 <= res.status < 300:
                        # (an answer of 2xx that does not parse was cut on its way: no
                        # answer at all)
                        try:
                            return take(res)
                        except ValueError as e:
                            if deadline is not None and time.monotonic() >= deadline:
                                raise _Expired from e
                            if last or not again(0):
                                raise
                            failure = e
                    elif last or not again(res.status):
                        raise self._refusal(res)
                    else:
                        failure = self._refusal(res)
                finally:
                    # (an answer not read to its end leaves the connection mid-answer)
                    if not res.isclosed():
                        conn.close()
            except _NO_ANSWER as e:
                # (a try the deadline cut short, even the last: the wait ran out, no error)
                if deadline is not None and time.monotonic() >= deadline:
                    raise _Expired from e
                if last or not again(0):
                    raise
                failure = e
            wait = self._backoff * 2**tries
            if deadline is not None:
                wait = min(wait, max(deadline - time.monotonic(), 0))
            time.sleep(wait)
            if deadline is not None and time.monotonic() >= deadline:
                raise _Expired from failure
        raise AssertionError("unreachable")

    def _kept(self) -> http.client.HTTPConnection:
        """This thread's connection kept open between requests: a new one if there is none or
        the door closed it (readable while idle: its end, or bytes no request asked for)."""
        # Limitation: a close that crosses the request on the wire is still the request's lost
        # answer (an append is not sent again); a retry on a fresh connection if one shows
        kept = getattr(self._local, "kept", None)
        if kept is None:
            kept = self._local.kept = _Kept(self._conns, self._conns_lock)
        conn = kept.box[0]
        if conn is not None and conn.sock is not None and not _readable(conn.sock):
            return conn
        new = kept.box[0] = self._connect(self._timeout)
        with self._conns_lock:
            self._conns.discard(conn)
            self._conns.add(new)
        if conn is not None:
            conn.close()
        return new

    def _idempotent(
        self, method: str, path: str, timeout: float | None = None, deadline: float | None = None
    ) -> dict[str, Any]:
        return self._ask(method, path, None, lambda status: status in (0, 429, 502, 503), None, timeout, deadline)

    def append(self, stream: str, body: bytes | str) -> dict[str, Any]:
        """Appends one event (a `str` is sent as UTF-8): where it is stored
        (`writer`, `epoch`, `seq`).

        Stored at least once, not exactly once: the door gives an append no identity, so the
        only one sent again is one the door refused before reading it (429, over the rate).
        An append that fails any other way (503, a connection lost) may be stored: the caller
        decides whether a second copy is worse than none."""
        body = body.encode() if isinstance(body, str) else body
        return self._ask("POST", _path(stream) + "/events", body, lambda status: status == 429)

    def writer(self, stream: str, writer: str | None = None, epoch: int | None = None) -> Writer:
        """A writer of `stream` that encodes its events itself and sends what each adds to
        what its writer log holds: see `Writer`. `writer` and `epoch` name the log (a random
        name and now, in nanoseconds; an epoch of 0 is one like any other). Two writers never
        share a writer and epoch. A writer resumed at an `epoch` saved before must send an
        event whose outcome was unknown again with the same bytes, or take a new epoch: other
        bytes at the same sequence are a conflict, and the nodes may keep either."""
        epoch = _epoch_now() if epoch is None else epoch
        return Writer(self, stream, writer or f"sdk-{uuid.uuid4().hex[:16]}", epoch)

    def claim(self, stream: str, encode: bool = False) -> Owner:
        """Takes `stream` over as its owner, at a new epoch, through the gateway, which holds
        the owner for this claim's appends: see `Owner`. Every event below its `next_seq` is
        acknowledged, and an owner of an older claim is fenced. With `encode`, its appends are
        encoded."""
        at = self._idempotent("POST", _path(stream) + "/claim")
        o = Owner(self, stream, at["epoch"], at["next_seq"], encode)
        o.last_checkpoint, o.last_handoff = at.get("checkpoint"), at.get("last_handoff")
        return o

    def fork(self, stream: str, at: int, to: str) -> Owner | None:
        """Forks owned `stream` at sequence number `at` to owned stream `to`, under the same prefix:
        `to` reads as `stream`'s first `at` events, then a fork event `{"at","from","type":
        "fork"}` at `at`. The owner of `to`'s new claim, whose events go on at `at + 1`; None if
        `to` already is this fork whole (claim it to write). Asked again, it goes on where a fork
        cut short got to. Refused: `ForkRefused` (409), `Forbidden` (403: outside the key's prefix).
        None can be this caller's own fork: a retry after its answer was lost finds it whole."""
        body = json.dumps({"at": at, "to": to}).encode()
        try:
            f = self._ask("POST", _path(stream) + "/fork", body, lambda status: status in (0, 429, 502, 503))
        except Leader0Error as e:
            if e.status != 409 or e.code not in _FORK_REFUSED:
                raise
            refused = ForkRefused(e.status, str(e), e.code)
            if hasattr(e, "len"):
                setattr(refused, "len", getattr(e, "len"))  # noqa: B009, B010
            raise refused from None
        return None if f.get("whole") else Owner(self, to, f["epoch"], f["next_seq"], False)

    def owner(self, stream: str, epoch: int, next_seq: int | None = None, encode: bool = False) -> Owner:
        """The owner of a claim of `stream` made before (by this process or another that kept
        its `epoch`): no request until its first append."""
        return Owner(self, stream, epoch, next_seq, encode)

    def journal(self, stream: str) -> Journal:
        """An agent's journal of its tool calls in `stream`: claims it, fencing every replica
        that claimed it before, and reads what is recorded. See `Journal`."""
        return Journal(self.claim(stream))

    def read(
        self,
        stream: str,
        cursor: str = "",
        max_bytes: int | None = None,
        from_time_us: int | None = None,
        timeout: float | None = None,
        _deadline: float | None = None,
    ) -> Page:
        """The events after `cursor` ("" is the stream's start), whole, and the position
        after them. No events: the stream ends here, for now. `from_time_us` (in place of
        `cursor`): from the first event the service stored at or after that time,
        microseconds since 1970. `timeout`: seconds each try waits for the answer, in place of
        the client's."""
        q = _query(cursor=cursor, from_time=from_time_us, max_bytes=max_bytes)
        return _page(self._idempotent("GET", f"{_path(stream)}/events?{q}", timeout, _deadline))

    def tail(self, stream: str, cursor: str = "", from_time_us: int | None = None) -> Iterator[Page]:
        """Follows the stream from `cursor`: each page of events as it is stored, for as long
        as it is iterated. A connection that drops is opened again from the position after
        the last page given, so no event is lost and none comes twice. Raises what the
        service will not change its mind about (401, 403, 400, 404), and what trying again
        cannot change: no such host, a certificate it does not trust, an answer that does not
        parse (`ValueError`)."""
        tries = 0
        while True:
            conn = None
            try:
                q = _query(cursor=cursor, from_time=from_time_us)
                conn, res = self._send("GET", f"{_path(stream)}/tail?{q}", None, self._idle)
                if 300 <= res.status < 500 and res.status != 429:
                    raise self._refusal(res)
                for message in _sse(res) if res.status == 200 else ():
                    # the door ends a tail it cannot go on with by saying why: connect
                    # again, and the answer to that says whether it is for good
                    if message.get(b"event") == b"error":
                        break
                    if b"data" in message:
                        page = _page(json.loads(message[b"data"]))
                        # (on from the page: the time was where it started)
                        cursor, from_time_us, tries = page.cursor, None, 0
                        yield page
            except _NO_ANSWER as e:
                if _permanent(e):
                    raise
                # anything else is the connection's: again, from the last position
            finally:
                if conn:
                    conn.close()
            time.sleep(self._backoff * 2 ** min(tries, 6))
            tries += 1

    def send(self, stream: str, message: Message) -> dict[str, Any]:
        """Sends `message` to `stream`, an agent's inbox or a requester's reply stream (a stream
        under `<prefix>/agents/`, which the door keeps raw), as the Rust SDK's
        `Producer::message` does: its correlation id its dedup id,
        so a message sent again is stored once where the nodes keep dedup ids.
        Sent again after no answer, 429, 502 or 503: a duplicate is a reader's to pass over (a
        reply is taken by its id). Where it is stored."""
        headers = {"Leader0-Dedup-Id": quote(message.id, safe="")}
        again = lambda status: status in (0, 429, 502, 503)  # noqa: E731
        return self._ask("POST", _path(stream) + "/events", message.encode(), again, headers)

    def requester(self, reply_to: str, cursor: str | None = None) -> Requester:
        """A requester whose replies come to `reply_to` (a stream of its own under
        `<prefix>/agents/`, e.g. `acme/agents/<requester>/replies`; else `ValueError`: one
        request at a time). `cursor`: the position it saved, to wait again after a restart. See `Requester`."""
        return Requester(self, reply_to, cursor)

    def mailbox(self, prefix: str, id: str) -> Mailbox:
        """Agent `id`'s mailbox, from where its group (`id`) committed. See `Mailbox`."""
        return Mailbox(self, prefix, id)

    def delete(self, stream: str) -> dict[str, Any]:
        """Deletes the stream: everything appended to it before the delete is applied. Like
        an append, sent again only after 429: a delete that was applied and is sent again also
        deletes what another writer appended in between."""
        return self._ask("DELETE", _path(stream), None, lambda status: status == 429)

    def list(self, prefix: str | None = None, after: str | None = None, limit: int | None = None) -> dict[str, Any]:
        """The names of the streams under `prefix` (the key's own, if it has one) that hold
        something, after the name `after`: `{"streams": [...], "more": bool}`."""
        return self._idempotent("GET", "/v1/streams?" + _query(prefix=prefix, after=after, limit=limit))

    def usage(self, from_ms: int | None = None, to_ms: int | None = None) -> dict[str, Any]:
        """What the key used in `[from_ms, to_ms)`, and the last sample of what it stores."""
        return self._idempotent("GET", "/v1/usage?" + _query(from_ms=from_ms, to_ms=to_ms))


_last_epoch, _epoch_lock = 0, threading.Lock()


def _epoch_now() -> int:
    """A writer's epoch: the wall clock in nanoseconds, above every one this process took
    before, whatever the clock read. Two taken at once, or on a clock that read the same twice
    or went back, are never the same (two writers never share a writer and epoch)."""
    global _last_epoch
    with _epoch_lock:
        _last_epoch = max(time.time_ns(), _last_epoch + 1)
        return _last_epoch


class Writer:
    """A writer log's writer (`Leader0.writer`): an agent's request that repeats the
    conversation crosses the network as what is new in it. Each event goes under a key that
    names its batch, so it is stored once however often it is sent: the same request again
    after no answer, 429, 502 or 503, up to `retries`. An append that still failed is sent
    again before the next one, so the log has no hole. One append at a time; two writers of
    one name and epoch are the same log, and must send the same events at the same times."""

    def __init__(self, leader0: Leader0, stream: str, writer: str, epoch: int):
        from .extents import Encoder

        self._leader0, self._path = leader0, _path(stream) + "/events"
        self.writer, self.epoch, self.seq = writer, epoch, 0
        self._encoder, self._lock = Encoder(), threading.Lock()
        self._pending: tuple[bytes, int, int, bytes] | None = None

    def _encode(self, body: bytes, time_us: int) -> tuple[bytes, int, int, bytes]:
        # (an event in a new log goes again from a reset: the old log's arena is not the new one's)
        return body, time_us, self.seq, self._encoder.encode(self.seq, body)

    def _send(self) -> dict[str, Any]:
        for conflict in (False, True):
            assert self._pending is not None
            body, time_us, seq, encoded = self._pending
            headers = {
                "Content-Type": "application/x-leader0-extents",
                "Idempotency-Key": f"{self.writer}:{self.epoch}:{seq}",
                "Leader0-Time-Us": str(time_us),
            }
            try:
                stored = self._leader0._ask("POST", self._path, encoded, lambda s: s in (0, 429, 502, 503), headers)
            except Leader0Error as e:
                # 400, 413: the event's for good. It is dropped, and its bytes with it: the
                # next event goes as a reset, at its sequence
                if e.status in (400, 413):
                    self._pending = None
                    self._encoder.park()
                    raise
                # 409: the key names other bytes (another writer of this log): nothing of this
                # one is stored, and it goes in a new log
                if e.status != 409 or conflict:
                    raise
                self.epoch, self.seq = self.epoch + 1, 0
                self._encoder.park()
                self._pending = self._encode(body, time_us)
                continue
            self.seq, self._pending = stored["next_seq"], None
            return stored
        raise AssertionError("unreachable")

    def append(self, body: bytes | str, time_us: int | None = None) -> dict[str, Any]:
        """Appends one event (a `str` is sent as UTF-8), of the time `time_us` (now, in
        microseconds since 1970): where it is stored, and `next_seq`. Appends from several
        threads go one after the other."""
        body = body.encode() if isinstance(body, str) else bytes(body)
        with self._lock:
            if self._pending:
                self._send()
            self._pending = self._encode(body, time.time_ns() // 1000 if time_us is None else time_us)
            return self._send()


class Owner:
    """The owner of a claim of a stream (`Leader0.claim`, `Leader0.owner`): the gateway holds it,
    under the claim's `epoch`. `next_seq`: the sequence number the next event takes, as far as
    this owner knows (None for a claim made elsewhere, until its first append). Appends from
    several threads go one after the other. A claim's `last_checkpoint` (`{"seq", "state"}`)
    and `last_handoff` (`{"seq", "from", "to", "note"}`): the stream's latest checkpoint, and
    its last event if a handoff (None: none)."""

    def __init__(self, leader0: Leader0, stream: str, epoch: int, next_seq: int | None, encode: bool):
        self._leader0, self._path = leader0, _path(stream) + "/events"
        self.stream, self.epoch, self.next_seq = stream, epoch, next_seq
        self.last_checkpoint: dict[str, Any] | None = None
        self.last_handoff: dict[str, Any] | None = None
        self._lock = threading.Lock()
        if encode:
            from .extents import Encoder

            self._encoder: Encoder | None = Encoder()
        else:
            self._encoder = None

    def read(self, from_seq: int = 0, max_bytes: int | None = None) -> dict[str, Any]:
        """The claim's log from sequence number `from_seq`, a page of it: `events`, each a
        `(seq, body)`, and `next_seq`, the sequence number the next event takes (the log as the
        gateway's owner holds it, up to what is acknowledged; no superseded owner's events)."""
        q = _query(**{"from": from_seq, "max_bytes": max_bytes})
        page = self._leader0._ask(
            "GET",
            f"{self._path}?{q}",
            None,
            lambda s: s in (0, 429, 502, 503),
            {"Leader0-Owner-Epoch": str(self.epoch)},
        )
        events = [
            (e["seq"], e["text"].encode() if "text" in e else base64.b64decode(e["base64"])) for e in page["events"]
        ]
        return {"events": events, "next_seq": page["next_seq"]}

    def append(self, body: bytes | str, expect_seq: int | None = None, time_us: int | None = None) -> dict[str, Any]:
        """Appends one event (a `str` is sent as UTF-8) at the stream's next sequence number,
        of the time `time_us` (now, µs); with `expect_seq`, only at that one (`SeqMismatch`):
        `epoch`, `seq`, `next_seq`. Sent again only after 429: one whose answer was lost may be
        stored, and the gateway then answers this claim `Reclaim`."""
        body = body.encode() if isinstance(body, str) else bytes(body)
        time_us = time.time_ns() // 1000 if time_us is None else time_us
        headers = {"Leader0-Owner-Epoch": str(self.epoch), "Leader0-Time-Us": str(time_us)}
        if expect_seq is not None:
            headers["Leader0-Expect-Seq"] = str(expect_seq)
        with self._lock:
            if self._encoder:
                headers["Content-Type"] = "application/x-leader0-extents"
                # (a claim made elsewhere, its next sequence not known here: a reset, and the
                # next one too, from where it is told)
                body = self._encoder.encode(self.next_seq or 0, body)
                if self.next_seq is None:
                    self._encoder.park()
            try:
                stored = self._leader0._ask("POST", self._path, body, lambda s: s == 429, headers)
            except BaseException:
                # (an event not stored, or not known to be: the next one names none of its bytes)
                if self._encoder:
                    self._encoder.park()
                raise
            self.next_seq = stored["next_seq"]
            return stored

    def checkpoint(self, state: object, expect_seq: int | None = None) -> dict[str, Any]:
        """Appends a checkpoint of `state` (JSON), as `append` does: the next claim is told it,
        and the nodes' retention keeps the stream from it."""
        return self._control("checkpoint", state, expect_seq)

    def handoff(self, to: str, note: str = "", expect_seq: int | None = None) -> dict[str, Any]:
        """Appends a handoff to `to`, with `note`, as `append` does: advisory, it fences no
        one; the next claim is told it while it is the stream's last event."""
        return self._control("handoff", {"to": to, "note": note}, expect_seq)

    def _control(self, kind: str, value: object, expect_seq: int | None) -> dict[str, Any]:
        headers = {"Leader0-Owner-Epoch": str(self.epoch), "Content-Type": "application/json"}
        if expect_seq is not None:
            headers["Leader0-Expect-Seq"] = str(expect_seq)
        at = self._path[: -len("/events")] + "/" + kind
        with self._lock:
            # (the gateway's arena of encoded events ends at an event that is not one)
            if self._encoder:
                self._encoder.park()
            stored = self._leader0._ask("POST", at, json.dumps(value).encode(), lambda s: s == 429, headers)
            self.next_seq = stored["next_seq"]
            return stored


_T = TypeVar("_T")


class Journal:
    """An agent's journal of its tool calls (`Leader0.journal`).
    `step(id, fn)` returns the result recorded for `id`, or runs `fn` and records its result
    (JSON) at the end it read (`Leader0-Expect-Seq`). A replica a newer claim superseded is
    refused (`Fenced`) and records nothing: its `fn` may have run, and the live replica runs
    the step itself. Each step is recorded once; its tool runs again only where a run's result
    was never recorded (make a tool with side effects idempotent, or check before it acts).
    `Reclaim` and an outcome not known: take a new journal. Steps from several threads go one
    at a time."""

    def __init__(self, owner: Owner) -> None:
        self._owner, self._lock = owner, threading.Lock()
        self._recorded: dict[str, Any] = {}
        self.stream, self.epoch = owner.stream, owner.epoch
        self._replay()

    def _replay(self) -> None:
        start = 0
        while True:
            page = self._owner.read(start)
            for seq, body in page["events"]:
                start = seq + 1
                try:
                    entry = json.loads(body)
                except ValueError:
                    continue  # (not a journal's entry)
                # (an entry: a string step and a result that is present, null too:
                # clients/fixtures/journal.json)
                if isinstance(entry, dict) and isinstance(entry.get("step"), str) and "result" in entry:
                    self._recorded.setdefault(entry["step"], entry["result"])
            self._owner.next_seq = page["next_seq"]
            if not page["events"] or start >= page["next_seq"]:
                return

    def step(self, id: str, fn: Callable[[], _T]) -> _T:
        """The result recorded for step `id`, or `fn()`'s result, recorded."""
        with self._lock:
            if id in self._recorded:
                return cast(_T, self._recorded[id])
            result = fn()
            body = json.dumps({"step": id, "result": result})
            try:
                self._owner.append(body, expect_seq=self._owner.next_seq)
            except SeqMismatch:
                # (the log's end is not where it was read: read again, and it may be recorded)
                self._replay()
                if id in self._recorded:
                    return cast(_T, self._recorded[id])
                self._owner.append(body, expect_seq=self._owner.next_seq)
            self._recorded[id] = result
            return result


# How often an idle wait (`Requester.reply`, `Mailbox.next`) looks again, in seconds; it starts no
# look with less than this left before its deadline.
POLL = 0.05


class Requester:
    """A requester (`Leader0.requester`): sends a request at a time
    and takes its reply by correlation id from its reply stream, as the Rust SDK's
    `Consumer::reply`. `cursor` is where it reads its replies on from: save it with a request
    to wait again after a restart."""

    def __init__(self, leader0: Leader0, reply_to: str, cursor: str | None):
        if not _agent_stream(reply_to):
            raise ValueError(f"a reply stream is an agent stream, <prefix>/agents/...: {reply_to}")
        self._leader0, self.reply_to, self.cursor = leader0, reply_to, cursor

    def request(self, stream: str, body: bytes | str, id: str | None = None) -> str:
        """Sends a request (`body`) to `stream` under `id` (a random one): the id. Its reply
        stream's position is taken first, so a reply that comes before the wait is read."""
        # the reply stream's position now: a seek to now (one, for a requester's first request;
        # counted against the append rate as a seek), past the replies stored before it
        if self.cursor is None:
            now_us = time.time_ns() // 1000
            self.cursor = self._leader0.read(self.reply_to, max_bytes=1, from_time_us=now_us).cursor
        id = id or str(uuid.uuid4())
        self._leader0.send(stream, Message(id, self.reply_to, body))
        return id

    # Limitation: polls every `POLL`, as the Rust SDK's `reply`; a tail if reply latency matters
    def reply(self, id: str, timeout: float = 30.0) -> Message | None:
        """The reply to request `id`, passing over every other (a late reply to a request
        given up, a duplicate), or None if none came in `timeout` seconds."""
        deadline = time.monotonic() + timeout
        wait = None  # (the first read is the client's own: a zero timeout still looks once)
        while True:
            try:
                # (a read the door answers with a retryable error is sent again only while
                # the deadline allows: a zero timeout's one look is not bounded by it)
                page = self._leader0.read(
                    self.reply_to, self.cursor or "", timeout=wait, _deadline=deadline if timeout > 0 else None
                )
            except _Expired:
                return None
            got = _messages(page, self.reply_to)
            self.cursor = page.cursor
            found = next((m for m in got if m.id == id), None)
            if found is not None:
                return found
            left = deadline - time.monotonic()
            if left <= 0:
                return None
            wait = min(left, self._leader0._timeout)
            if not page.events:
                # (a look with less than a poll's interval left could only time out, and a try
                # timed out closes the kept connection: the wait is over)
                if left <= POLL:
                    return None
                time.sleep(min(POLL, left - POLL))


class Mailbox:
    """Agent `id`'s mailbox (`inbox(prefix, id)`), read as the Rust SDK's `Client::mailbox`:
    from where its group (`id`) committed, else its start, so what is sent while it is down
    waits for it. `commit` once its replies are sent."""

    def __init__(self, leader0: Leader0, prefix: str, id: str):
        self._leader0, self.stream = leader0, inbox(prefix, id)
        self._at = f"{_path(self.stream)}/cursor?{_query(group=id)}"
        self._cursor: str | None = None

    def next(self, wait: float = 30.0) -> list[Message]:
        """The next messages: those there, or the first to come in `wait` seconds; none after."""
        if self._cursor is None:
            self._cursor = self._leader0._idempotent("GET", self._at)["cursor"]
        deadline = time.monotonic() + wait
        while True:
            try:
                # (a retried read only while the wait allows, as `Requester.reply`'s: a zero
                # wait's one look is not bounded by it)
                page = self._leader0.read(self.stream, self._cursor, _deadline=deadline if wait > 0 else None)
            except _Expired:
                return []
            # (no look with less than a poll's interval left: it could only time out, and a try
            # timed out closes the kept connection)
            left = deadline - time.monotonic()
            if page.events or left <= POLL:
                got = _messages(page, self.stream)
                self._cursor = page.cursor
                return got
            time.sleep(min(POLL, left - POLL))

    def commit(self) -> None:
        """Commits what it read as its group's position: a restart reads on from here."""
        if self._cursor is not None:
            again = lambda status: status in (0, 429, 502, 503)  # noqa: E731
            self._leader0._ask("POST", self._at, self._cursor.encode(), again)
