"""The asyncio client: a connection a node, opened on first use and dropped on any failure, its
requests multiplexed by request id. What each call does mirrors the C SDK's (clients/c/src/client.c)
and the Go SDK's (clients/go/client.go): the comments name the function."""

from __future__ import annotations

import asyncio
import contextlib
import enum
import random
import socket
import ssl
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass, field
from types import TracebackType
from typing import Any

from . import wire
from .errors import (
    Closed,
    InvalidArgument,
    Leader0Error,
    NotSent,
    OldProtocol,
    OutcomeUnknown,
    OwnerAnswer,
    OwnerRefused,
    ProtocolError,
    Refused,
    RemoteError,
    StillInFlight,
    Timeout,
    TransportError,
)
from .wire import Codec, Cursor, Event, EventIn

RPC_TIMEOUT = 1.5
APPEND_DEADLINE = 30.0
NODES_AGE = 10.0
MAX_BATCH_EVENTS = 4096
MAX_PRODUCER_BYTES = 1 << 20
#: the batches a producer keeps waiting for their acks, and their bytes (Go's MaxInFlight)
MAX_IN_FLIGHT = 128
MAX_IN_FLIGHT_BYTES = 8 * MAX_PRODUCER_BYTES
OWNER_WRITER = "__owner"


def _need(n: int) -> int:
    """As many of n nodes as meet every two a batch is acknowledged on."""
    return n - min(n, 2) + 1


def _text(b: bytes) -> str:
    return bytes(b[:200]).decode(errors="replace")


@dataclass(frozen=True)
class _Addr:
    text: str
    tls: bool
    host: str
    port: int


def _split_addr(a: str) -> _Addr:
    """ "tcp://host:port" or "tls://host:port" ([v6]:port too)."""
    if not isinstance(a, str) or not a.startswith(("tcp://", "tls://")):
        raise InvalidArgument(f"leader0: a node's address is tcp://host:port or tls://host:port: {a!r}")
    rest = a[6:]
    host, _, port = rest.rpartition(":")
    if host.startswith("["):
        if not host.endswith("]"):
            raise InvalidArgument(f"leader0: a bad address: {a!r}")
        host = host[1:-1]
    if not host or not port.isdigit() or not 0 < int(port) < 65536:
        raise InvalidArgument(f"leader0: a bad address: {a!r}")
    return _Addr(a, a.startswith("tls://"), host, int(port))


async def _read_frame(r: asyncio.StreamReader) -> tuple[int, int, bytes]:
    kind, rid, n = wire.frame_header(await r.readexactly(13))
    return kind, rid, await r.readexactly(n)


def _close_writer(w: asyncio.StreamWriter) -> None:
    with contextlib.suppress(Exception):
        w.close()


class _Link:
    """A connection after its hello, its answers matched to its requests by id by a reader task."""

    def __init__(self, r: asyncio.StreamReader, w: asyncio.StreamWriter, name: str) -> None:
        self.r, self.w, self.name = r, w, name
        self.next_id = 2  # (1: the hello's)
        self.pending: dict[int, asyncio.Future[tuple[int, bytes]]] = {}
        self.dead: Leader0Error | None = None
        self.task = asyncio.get_running_loop().create_task(self._read())

    async def _read(self) -> None:
        try:
            while True:
                kind, rid, body = await _read_frame(self.r)
                f = self.pending.pop(rid, None)  # (an answer to a request given up on: skipped)
                if f is not None and not f.done():
                    f.set_result((kind, body))
        except (asyncio.IncompleteReadError, OSError, ProtocolError):
            self.fail(TransportError(f"leader0: {self.name}: connection closed"))
        except asyncio.CancelledError:
            self.fail(TransportError(f"leader0: {self.name}: connection closed"))
            raise

    def fail(self, e: Leader0Error) -> None:
        if self.dead is None:
            self.dead = e
        for f in self.pending.values():
            if not f.done():
                f.set_exception(e)
                f.exception()  # (retrieved: no warning for one nobody waits on)
        self.pending.clear()
        _close_writer(self.w)

    def close(self) -> None:
        self.task.cancel()
        self.fail(TransportError(f"leader0: {self.name}: connection closed"))

    def start(self, kind: int, body: bytes) -> asyncio.Future[tuple[int, bytes]]:
        """Writes a request: its answer's future."""
        if self.dead is not None:
            raise self.dead
        rid = self.next_id
        self.next_id += 1
        f: asyncio.Future[tuple[int, bytes]] = asyncio.get_running_loop().create_future()
        self.pending[rid] = f
        self.w.write(wire.encode_frame(kind, rid, body))
        return f


class Start(enum.Enum):
    """Where a consumer starts."""

    BEGINNING = 0
    END = 1
    #: the first batch logged at or after ``time_ms``
    TIME = 2
    #: the group's committed position, else the beginning
    COMMITTED_OR_BEGINNING = 3
    COMMITTED_OR_END = 4


@dataclass(frozen=True)
class BatchIn:
    """One batch of :meth:`Client.append_many`: its identity and its events."""

    stream: str
    writer: str
    epoch: int
    first_seq: int
    events: Sequence[EventIn]


@dataclass(frozen=True)
class OwnedEvent:
    """An event an owner appends: its time in µs and its payload."""

    time_us: int
    payload: bytes


@dataclass(frozen=True)
class Handoff:
    """An owned stream's last event when it is a handoff: its number, the epoch it is from, to whom
    and its note."""

    seq: int
    from_epoch: int
    to: str
    note: str


@dataclass(frozen=True)
class Changed:
    """A part of a feed's change's answer: the streams added, removed, and refused with why."""

    added: list[str] = field(default_factory=list)
    removed: list[str] = field(default_factory=list)
    refused: list[tuple[str, str]] = field(default_factory=list)


@dataclass
class _Tries:
    """An append's attempts so far: whether one may have stored it, why the last did not settle
    it, and whether its deadline passed unsettled."""

    attempt: int = 0
    unknown: bool = False
    expired: bool = False
    last: Leader0Error | None = None


class Client:
    """A client of the nodes at ``nodes`` (``tcp://host:port``, or ``tls://host:port``),
    presenting ``token``. It dials nothing yet. Use it in one event loop.

    ``rpc_timeout``: how long a request waits for its node's answer, and a dial for its node (s).
    ``append_deadline``: how long an append is tried on the nodes in turn before its outcome is
    unknown (s). ``ca_file`` / ``ssl_context``: what a ``tls://`` node's certificate is checked
    against (default: the system's CAs); ``server_name``: the name it is checked for (default: the
    address's host)."""

    def __init__(
        self,
        nodes: Sequence[str],
        token: str,
        *,
        rpc_timeout: float = RPC_TIMEOUT,
        append_deadline: float = APPEND_DEADLINE,
        ca_file: str | None = None,
        server_name: str | None = None,
        ssl_context: ssl.SSLContext | None = None,
    ) -> None:
        if isinstance(nodes, str) or not nodes:
            raise InvalidArgument("leader0: no nodes")
        self._addrs = [_split_addr(a) for a in nodes]
        self._token = token
        self.rpc_timeout = rpc_timeout
        self.append_deadline = append_deadline
        self._ca_file, self._server_name, self._ssl = ca_file, server_name, ssl_context
        self._links: list[_Link | None] = [None] * len(self._addrs)
        self._locks = [asyncio.Lock() for _ in self._addrs]
        self._closed = False

    @property
    def nodes(self) -> list[str]:
        return [a.text for a in self._addrs]

    async def __aenter__(self) -> Client:
        return self

    async def __aexit__(self, t: type[BaseException] | None, v: BaseException | None, tb: TracebackType | None) -> None:
        await self.close()

    async def close(self) -> None:
        """Closes every connection of the client's: a request after it is :class:`Closed`. A
        producer's, a tail's and a feed's own connections are closed by their own ``close``."""
        self._closed = True
        tasks = []
        for i, link in enumerate(self._links):
            if link is not None:
                link.close()
                tasks.append(link.task)
                self._links[i] = None
        await asyncio.gather(*tasks, return_exceptions=True)

    def preferred(self, stream: str) -> int:
        """The node a stream's requests try first: xxh3(stream) % nodes, as every SDK picks it."""
        return wire.xxh3_64(stream.encode()) % len(self._addrs)

    # ---- connections ----

    def _tls(self) -> ssl.SSLContext:
        if self._ssl is None:
            ctx = ssl.create_default_context(cafile=self._ca_file)
            ctx.minimum_version = ssl.TLSVersion.TLSv1_2
            # (as the C and Go SDKs check a node's chain: Python 3.13's strict X.509 checks also
            # refuse a CA without a key usage extension, which they take)
            ctx.verify_flags &= ~getattr(ssl, "VERIFY_X509_STRICT", 0)
            self._ssl = ctx
        return self._ssl

    async def _dial(self, i: int, deadline: float) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        """Opens node i and says hello (``dial``): the node answers an accepted hello with an Ack
        of its peer protocol, and closes the connection otherwise. Every failure here sent the
        request nothing: NotSent (or OldProtocol)."""
        if self._closed:
            raise Closed("leader0: client closed")
        a = self._addrs[i]
        loop = asyncio.get_running_loop()
        try:
            ctx = self._tls() if a.tls else None
            r, w = await asyncio.wait_for(
                asyncio.open_connection(
                    a.host, a.port, ssl=ctx, server_hostname=(self._server_name or a.host) if ctx else None
                ),
                max(deadline - loop.time(), 0.001),
            )
        except ssl.SSLError as e:
            raise NotSent(f"leader0: TLS to {a.text}: {e}") from None
        except asyncio.TimeoutError:
            raise NotSent(f"leader0: cannot connect to {a.text}: no answer in time") from None
        except OSError as e:
            raise NotSent(f"leader0: cannot connect to {a.text}: {e}") from None
        sock = w.get_extra_info("socket")
        if sock is not None:
            with contextlib.suppress(OSError):
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        try:
            w.write(wire.encode_frame(wire.K_HELLO, 1, wire.ctl_hello(self._token)))
            kind, _, body = await asyncio.wait_for(_read_frame(r), max(deadline - loop.time(), 0.001))
        except (asyncio.IncompleteReadError, asyncio.TimeoutError, OSError, ProtocolError) as e:
            _close_writer(w)
            why = "no answer in time" if isinstance(e, asyncio.TimeoutError) else "connection closed"
            raise NotSent(
                f"leader0: hello to {a.text}: {why} (a token the node does not take closes the connection)"
            ) from None
        if kind == wire.K_ERROR:
            _close_writer(w)
            raise NotSent(f"leader0: hello to {a.text} refused: {_text(body)}")
        proto = int.from_bytes(body[:4], "little") if kind == wire.K_ACK and len(body) >= 4 else 0
        if proto < wire.OLDEST_PEER_PROTOCOL:
            _close_writer(w)
            raise OldProtocol(
                f"leader0: an older node: {a.text}: a node of peer protocol {proto} "
                f"(0: its hello answer says none): this client speaks {wire.PEER_PROTOCOL}"
            )
        return r, w

    async def _link(self, i: int, deadline: float) -> _Link:
        link = self._links[i]
        if link is not None and link.dead is None:
            return link
        async with self._locks[i]:
            link = self._links[i]
            if link is not None and link.dead is None:
                return link
            r, w = await self._dial(i, deadline)
            link = _Link(r, w, self._addrs[i].text)
            self._links[i] = link
            return link

    def _drop(self, i: int, link: _Link) -> None:
        link.close()
        if self._links[i] is link:
            self._links[i] = None

    async def _call(self, i: int, kind: int, body: bytes) -> tuple[int, bytes]:
        """One request to node i and its answer (``Client.call``); on any failure the link is
        dropped, so a hung connection is not reused. NotSent: it was sent nothing."""
        if self._closed:
            raise Closed("leader0: client closed")
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.rpc_timeout
        link = await self._link(i, deadline)
        name = self._addrs[i].text
        try:
            f = link.start(kind, body)
            await asyncio.wait_for(link.w.drain(), max(deadline - loop.time(), 0.001))
            k, b = await asyncio.wait_for(f, max(deadline - loop.time(), 0.001))
        except asyncio.TimeoutError:
            self._drop(i, link)
            raise Timeout(f"leader0: {name}: no answer in time") from None
        except (TransportError, OSError):
            self._drop(i, link)
            if self._closed:
                raise Closed("leader0: client closed") from None
            raise TransportError(f"leader0: {name}: connection closed") from None
        if k == wire.K_ERROR:
            raise RemoteError(f"leader0: remote error from {name}: {_text(b)}")
        return k, b

    async def _control(self, start: int, req: bytes) -> tuple[int, dict[str, Any]]:
        """A control request to the first node that answers, from ``start`` round-robin."""
        n = len(self._addrs)
        last: Leader0Error = NotSent("leader0: no node answered")
        for k in range(n):
            i = (start + k) % n
            try:
                kind, b = await self._call(i, wire.K_CONTROL, req)
                if kind != wire.K_CONTROL_RESP:
                    raise ProtocolError(f"leader0: {self._addrs[i].text}: an answer of frame kind {kind}")
                d = wire.parse_json(b)
                if not isinstance(d, dict):
                    raise ProtocolError(f"leader0: {self._addrs[i].text}: an answer that does not read")
                return i, d
            except Closed:
                raise
            except Leader0Error as e:
                last = e
        raise last

    # ---- appends ----

    def _settle(
        self, t: _Tries, err: Leader0Error | None, kind: int = 0, ack: bytes = b""
    ) -> tuple[bool, Leader0Error | None]:
        """Takes an attempt's answer (``settle``): whether it settles the append, and its outcome."""
        if isinstance(err, (OldProtocol, Closed)):  # (a deployment to fix, or the client closed)
            return True, OutcomeUnknown(f"{err}; an attempt before may have stored it") if t.unknown else err
        if err is not None:
            t.unknown = t.unknown or not isinstance(err, NotSent)
            t.last = err
            return False, None
        if kind != wire.K_ACK or len(ack) != 10:
            t.last = ProtocolError(f"leader0: bad ack (kind {kind}, {len(ack)} bytes)")
            return False, None
        s = ack[0]
        if s in (0, 1):  # Ok, Duplicate
            return True, None
        if s in (2, 4):  # Conflict, Rejected: none of it stored, unless an attempt before may have
            msg = f"leader0: append refused (status {s})"
            if t.unknown:
                return True, OutcomeUnknown(msg + " after an attempt whose outcome was unknown")
            return True, Refused(msg)
        t.unknown = True  # (Unknown: fewer copies than asked; retry)
        t.last = OutcomeUnknown(f"leader0: append outcome unknown (status {s}, {ack[1]} copies)")
        return False, None

    async def _append_from(self, node: int, body: bytes, t: _Tries, deadline: float) -> Leader0Error | None:
        """Sends an Append body (u8 copies | batch) from ``node`` on, round-robin, the same bytes,
        until it settles or the deadline (``appendQueued``)."""
        n = len(self._addrs)
        loop = asyncio.get_running_loop()
        while True:
            t.attempt += 1
            try:
                kind, resp = await self._call(node % n, wire.K_APPEND, body)
                settled, out = self._settle(t, None, kind, resp)
            except Leader0Error as e:
                settled, out = self._settle(t, e)
            if settled:
                return out
            if loop.time() >= deadline:
                t.expired = True
                msg = f"leader0: append outcome unknown after {t.attempt} attempts: {t.last}"
                if t.unknown:
                    return OutcomeUnknown(msg)
                return NotSent(f"leader0: append not sent: no node took it in {t.attempt} attempts: {t.last}")
            node = (node + 1) % n
            if t.attempt % n == 0:
                await _backoff(t.attempt // n, deadline)

    def _copies(self, copies: int) -> int:
        return copies if copies else min(len(self._addrs), 2)

    async def append(
        self,
        stream: str,
        writer: str,
        epoch: int,
        first_seq: int,
        events: Sequence[EventIn],
        codec: Codec = Codec.NONE,
        copies: int = 0,
    ) -> None:
        """Appends one batch of writer log (stream, writer, epoch), its events numbered from
        ``first_seq``: its identity. Durable on ``copies`` nodes (0: two, or one with one node)
        when it returns. Tried on the stream's preferred node, then the next, with the same bytes
        (a retry the node takes as a duplicate) until ``append_deadline``.

        Raises :class:`Refused` (none of it is stored), :class:`OutcomeUnknown` (it may be), or
        :class:`NotSent` (no node took it: nothing is stored)."""
        b = wire.encode_batch(stream, writer, epoch, first_seq, events, codec)
        t = _Tries()
        loop = asyncio.get_running_loop()
        out = await self._append_from(
            self.preferred(stream), bytes([self._copies(copies)]) + b, t, loop.time() + self.append_deadline
        )
        if out is not None:
            raise out

    async def append_many(
        self, batches: Sequence[BatchIn], codec: Codec = Codec.NONE, copies: int = 0
    ) -> list[Leader0Error | None]:
        """Appends several batches: those of one preferred node in one AppendMany frame (an ack
        each), each one that does not settle there retried alone as :meth:`append` retries. Each
        batch's outcome, in order: None (stored) or its error."""
        n, cp = len(self._addrs), self._copies(copies)
        loop = asyncio.get_running_loop()
        deadline = loop.time() + self.append_deadline
        out: list[Leader0Error | None] = [None] * len(batches)
        bodies: list[bytes] = [b""] * len(batches)
        tries = [_Tries() for _ in batches]
        done = [False] * len(batches)
        for i, b in enumerate(batches):
            try:
                bodies[i] = bytes([cp]) + wire.encode_batch(b.stream, b.writer, b.epoch, b.first_seq, b.events, codec)
            except Leader0Error as e:
                out[i], done[i] = e, True
        # each preferred node's batches in frames of at most MAX_PARTS_PER_FRAME and of its bytes:
        # an ack each, in order (crates/models/src/append_many.rs)
        for node in range(n):
            mine = [i for i, b in enumerate(batches) if not done[i] and self.preferred(b.stream) == node]
            while mine:
                parts: list[int] = []
                size = 0
                while mine and len(parts) < wire.MAX_PARTS_PER_FRAME:
                    if parts and size + 4 + len(bodies[mine[0]]) > wire.MAX_FRAME_BYTES - 1024:
                        break
                    size += 4 + len(bodies[mine[0]])
                    parts.append(mine.pop(0))
                one = len(parts) == 1
                acks: list[bytes] = []
                err: Leader0Error | None = None
                try:
                    if one:
                        kind, resp = await self._call(node, wire.K_APPEND, bodies[parts[0]])
                        acks = [resp]
                    else:
                        kind, resp = await self._call(
                            node, wire.K_APPEND_MANY, wire.append_many_body(bodies[i] for i in parts)
                        )
                        if kind != wire.K_ACK:
                            raise ProtocolError(f"leader0: an answer of kind {kind} to appends")
                        acks = wire.split_acks(resp, len(parts))
                except Leader0Error as e:
                    err, kind = e, 0
                for j, i in enumerate(parts):
                    tries[i].attempt = 1
                    if err is not None:
                        done[i], out[i] = self._settle(tries[i], err)
                    else:
                        done[i], out[i] = self._settle(tries[i], None, kind, acks[j])
        # what did not settle there, alone, from the next node
        for i, b in enumerate(batches):
            if not done[i]:
                out[i] = await self._append_from(self.preferred(b.stream) + 1, bodies[i], tries[i], deadline)
        return out

    def producer(self, stream: str, writer: str, *, epoch: int | None = None, next_seq: int = 0) -> Producer:
        """A producer: one writer log of a stream, at a new epoch (the clock in ns, above every
        one this process took) numbering its events from 0, or at ``epoch`` from ``next_seq``."""
        return Producer(self, stream, writer, wire.epoch_now() if epoch is None else epoch, next_seq)

    # ---- the stream's nodes ----

    async def _readers(self, stream: str, start: int) -> tuple[list[int], int, bool, bool]:
        """The stream's nodes as the first node that answers from ``start`` has them (``nodesOf``),
        as this client's indexes, the one asked first first; how many the stream has; whether they
        keep a dedup window; whether a node said. Without an answer, every node from start."""
        n = len(self._addrs)
        its: list[int] = []
        total, dedup = n, False
        try:
            asked, d = await self._control(start, wire.ctl_stream("nodes", stream))
        except Closed:
            raise
        except Leader0Error:
            d = {}
            asked = start
        ns = d.get("nodes")
        if d.get("op") == "nodes" and isinstance(ns, list):
            total = len(ns)
            dedup = isinstance(d.get("dedup"), list)
            for m in ns:
                a = m.get("addr") if isinstance(m, dict) else None
                if not isinstance(a, str) or len(its) >= n:
                    continue
                for i, mine in enumerate(self._addrs):
                    if (not a and i == asked) or (a and a == mine.text):
                        its.append(i)
                        break
        if not its:
            return [(start + i) % n for i in range(n)], n, False, False
        if start in its:
            k = its.index(start)
            its[0], its[k] = its[k], its[0]
        return its, total, dedup, True

    # ---- positions ----

    async def _position(self, stream: str, group: str) -> tuple[Cursor | None, int]:
        """The group's position from enough of the client's nodes (``position``), and its
        generation: None if none has one."""
        req = wire.ctl_position(group, stream)
        n, start = len(self._addrs), self.preferred(stream)
        need, answered = _need(n), 0
        best: Cursor | None = None
        gen = 0
        bad: Leader0Error | None = None
        last: Leader0Error | None = None
        for k in range(n):
            if answered >= need:
                break
            try:
                kind, b = await self._call((start + k) % n, wire.K_CONTROL, req)
                d = wire.parse_json(b) if kind == wire.K_CONTROL_RESP else None
            except Closed:
                raise
            except Leader0Error as e:
                last = e
                continue
            if not isinstance(d, dict) or d.get("op") != "cursor":
                continue
            g = d.get("generation") or 0
            if not wire.is_u64(g):
                continue
            answered += 1
            if d.get("cursor") is None:
                continue
            try:
                x = Cursor.from_json(d["cursor"])
            except ProtocolError as e:
                bad = e
                continue
            if best is None or g > gen:
                best, gen = x, g
            elif g == gen:  # (the join of one generation's: per writer log the further)
                for w, ep, sq in x:
                    if (w, ep) not in best or sq > best.get(w, ep):
                        best.set(w, ep, sq)
        if bad is not None:
            raise bad
        if answered == 0:
            raise TransportError(f"leader0: no node answered for the position of {group} on {stream}: {last}")
        return best, gen

    async def position(self, stream: str, group: str) -> Cursor | None:
        """A group's committed position on a stream: None if none."""
        return (await self._position(stream, group))[0]

    async def _commit(self, node: int, stream: str, group: str, cursor: Cursor, gen: int) -> None:
        _, d = await self._control(node, wire.ctl_commit(group, stream, cursor, gen))
        if d.get("op") != "committed":
            raise ProtocolError(f"leader0: unexpected {d.get('op')!r} answer to a commit")

    async def rewind(self, stream: str, group: str, cursor: Cursor | None) -> None:
        """Takes a group back to ``cursor`` on purpose (None: the start), as a commit of its next
        generation, which every node keeps over any of the one before."""
        _, g = await self._position(stream, group)
        await self._commit(self.preferred(stream), stream, group, cursor or Cursor(), g + 1)

    # ---- consumers ----

    async def _cursor_at(self, stream: str, time_ms: int) -> Cursor:
        """The cursor at a time (``resolve``): the first batch logged at or after it (U64: the end)."""
        _, d = await self._control(self.preferred(stream), wire.ctl_cursor_at(stream, time_ms))
        if d.get("op") != "cursor":
            raise ProtocolError("leader0: unexpected answer to cursor_at")
        return Cursor.from_json(d.get("cursor"))

    async def consumer(
        self, stream: str, group: str | None = None, start: Start = Start.BEGINNING, *, time_ms: int = 0
    ) -> Consumer:
        """A reader of ``stream`` for ``group`` (None: none, it commits nowhere) from ``start``."""
        wire.check_name(stream)
        r = Consumer(self, stream, None, group)
        if start in (Start.COMMITTED_OR_BEGINNING, Start.COMMITTED_OR_END):
            if group is None:
                raise InvalidArgument("leader0: a committed position needs a group")
            cur, r._gen = await self._position(stream, group)
            if cur is not None:
                r._cursor = cur
            elif start == Start.COMMITTED_OR_END:
                r._cursor = await self._cursor_at(stream, wire.U64)
        elif start == Start.END:
            r._cursor = await self._cursor_at(stream, wire.U64)
        elif start == Start.TIME:
            r._cursor = await self._cursor_at(stream, time_ms)
        return r

    def consumer_at(self, stream: str, cursor: Cursor | None) -> Consumer:
        """A reader from a cursor the caller kept (None: the beginning); it has no group."""
        wire.check_name(stream)
        return Consumer(self, stream, cursor, None)

    # ---- tails and feeds ----

    async def tail(self, stream: str, cursor: Cursor | None = None) -> Tail:
        """A live feed of one stream from a cursor (None: the stream's start), on a connection of
        its own: on the stream's preferred node or the next that takes it."""
        wire.check_name(stream)
        t = Tail(self, stream, cursor.copy() if cursor else Cursor())
        await t._open()
        return t

    async def follow(self, streams: Sequence[str]) -> Follow:
        """A live feed of a set of streams (Go's Follow, Rust's subscribe_many): a part on each
        stream's preferred node (or the next that takes it), merged here. A feed has no position:
        one opened again starts from now. Events of one stream come in order; of two, in none."""
        for s in streams:
            wire.check_name(s)
        f = Follow(self)
        try:
            for node in range(len(self._addrs)):
                group = [s for s in streams if self.preferred(s) == node]
                if group:
                    await f._part(node, group)
            if not f._parts:
                await f._part(0, [])  # (an empty set: one, a change fills it)
        except BaseException:
            await f.close()
            raise
        return f

    # ---- streams ----

    async def latest(self, stream: str) -> list[tuple[bytes, bytes]]:
        """A compacted stream's newest value of every key, by key, merged from enough of its nodes."""
        its, _, _, _ = await self._readers(stream, self.preferred(stream))
        need = _need(len(its))
        req = wire.ctl_stream("latest", stream)
        docs: list[dict[str, Any]] = []
        for i in its:
            if len(docs) >= need:
                break
            try:
                kind, b = await self._call(i, wire.K_CONTROL, req)
                d = wire.parse_json(b) if kind == wire.K_CONTROL_RESP else None
            except Closed:
                raise
            except Leader0Error:
                continue
            if isinstance(d, dict) and d.get("op") == "latest":
                docs.append(d)
        if len(docs) < need:
            raise TransportError(f"leader0: {len(docs)} of the {need} nodes needed answered for latest of {stream}")
        return wire.merge_latest(docs)

    async def streams(self, prefix: str = "") -> list[str]:
        """The names of the streams with ``prefix`` that hold something, in order."""
        names: list[str] = []
        after = ""
        while True:
            _, d = await self._control(0, wire.ctl_streams(prefix, after, 1000))
            ns = d.get("names")
            if d.get("op") != "streams" or not isinstance(ns, list) or not all(isinstance(x, str) for x in ns):
                raise ProtocolError("leader0: unexpected answer to streams")
            names += ns
            if d.get("more") is not True or not ns:
                return names
            after = ns[-1]

    @staticmethod
    def _deleted_epoch(d: dict[str, Any]) -> int:
        if d.get("op") == "deleted" and wire.is_u64(d.get("epoch")):
            return int(d["epoch"])
        raise ProtocolError(f"leader0: unexpected answer: {str(d)[:100]}")

    async def _floor_at(self, start: int, stream: str) -> int:
        _, d = await self._control(start % len(self._addrs), wire.ctl_stream("floor", stream))
        return self._deleted_epoch(d)

    async def deleted_below(self, stream: str) -> int:
        """The epoch the stream is deleted below (0: never)."""
        return await self._floor_at(self.preferred(stream), stream)

    async def delete(self, stream: str) -> int:
        """Deletes the stream, every writer log of it on every node: the epoch it is deleted below,
        which a new writer of the name needs (at or above it).

        Sent to one node at most, the first from the stream's that takes the dial: a delete
        applied again would delete a writer that started in between. Unanswered, the stream's
        floor is asked of another: risen since, the delete took effect; else
        :class:`OutcomeUnknown` (:meth:`deleted_below` tells later). No node dialled:
        :class:`NotSent`."""
        n, node = len(self._addrs), self.preferred(stream)
        try:  # (asked of the next node: the delete's own may be the one that fails it)
            before: int | None = await self._floor_at(node + 1, stream)
        except Closed:
            raise
        except Leader0Error:
            before = None
        req = wire.ctl_stream("delete", stream)
        err: Leader0Error = NotSent("leader0: no node")
        for k in range(n):
            # (a node that cannot be dialled was sent nothing: the next is, as Rust's
            # MeshClient::once; one sent it and not answering may have applied it, and no other is)
            try:
                kind, b = await self._call((node + k) % n, wire.K_CONTROL, req)
            except NotSent as e:
                err = e
                continue
            except (RemoteError, Closed, OldProtocol):
                raise
            except Leader0Error as e:
                err = e
                break
            if kind != wire.K_CONTROL_RESP:
                raise ProtocolError(f"leader0: an answer of frame kind {kind} to a delete")
            return self._deleted_epoch(wire.parse_json(b) or {})
        if isinstance(err, NotSent):
            raise err
        if before is not None:
            try:
                now = await self._floor_at(node + 1, stream)
                if now > before:
                    return now
            except Closed:
                raise
            except Leader0Error:
                pass
        raise OutcomeUnknown(
            f"leader0: delete of {stream}: {err}; the stream was deleted below {before} before: "
            "once deleted_below is above that, the delete took effect"
        )

    # ---- owned streams ----

    async def _owner(self, node: int, head: dict[str, Any], tail: bytes = b"") -> tuple[int, dict[str, Any], bytes]:
        """One owner request to ``node`` (or, if it cannot be dialled, sent nothing, the next): the
        node that answered, its answer's head and tail; a refusal as its error."""
        body = wire.owner_request(head, tail)
        n = len(self._addrs)
        err: Leader0Error = NotSent("leader0: no node")
        for k in range(n):
            i = (node + k) % n
            try:
                kind, b = await self._call(i, wire.K_OWNER, body)
                break
            except NotSent as e:  # (one not dialled was sent nothing: the next holds no owner of it)
                err = e
        else:
            raise err
        if kind != wire.K_OWNER:
            raise ProtocolError(f"leader0: an owner's answer of frame kind {kind}")
        h, t = wire.owner_answer(b)
        if h["is"] == "refused":
            code = h.get("code") if isinstance(h.get("code"), str) else ""
            at = h.get("at") if wire.is_u64(h.get("at")) else 0
            why = h.get("why") if isinstance(h.get("why"), str) else ""
            assert isinstance(code, str) and isinstance(at, int) and isinstance(why, str)
            if code in ("fenced", "deleted"):
                raise OwnerRefused(code, at, why)
            if code == "malformed":
                raise OwnerRefused(code, 0, why)
            if code == "unknown":
                raise OutcomeUnknown(f"leader0: unknown: {why}")
            raise OwnerAnswer(code, at, why)
        return i, h, t

    async def takeover(self, stream: str, epoch: int) -> Owner:
        """Takes the stream over at ``epoch``, above every owner before it, on the node that runs
        it: a majority of its nodes promise. :class:`OwnerRefused` "fenced" if a majority promised
        a newer owner, "deleted" if the stream is deleted below epoch."""
        wire.check_name(stream)
        node, h, _ = await self._owner(self.preferred(stream), {"op": "claim", "stream": stream, "epoch": epoch})
        ck = h.get("ckpt")
        if h["is"] != "claimed" or not wire.is_u64(h.get("len")) or not (ck is None or wire.is_u64(ck)):
            raise ProtocolError("leader0: unexpected answer to a claim")
        return Owner(self, node, stream, epoch, h["len"], ck)

    async def own(self, stream: str) -> Owner:
        """Takes the stream over at a new epoch (the clock in ns, above every one this process
        took). A claim no node answered (its node gone mid-claim) is claimed again, newer: a newer
        claim fences whatever the lost one did (crates/models/src/owner_rpc.rs, Claim)."""
        for left in range(len(self._addrs), 0, -1):
            try:
                return await self.takeover(stream, wire.epoch_now())
            except TransportError:
                if left == 1:
                    raise
        raise AssertionError("unreachable")  # pragma: no cover


async def _backoff(round_: int, deadline: float) -> None:
    """The wait after ``round_`` rounds of an append's attempts over every node: 25 ms, doubled
    each round to 1 s, each drawn between half of it and all of it."""
    d = min(0.025 * (1 << min(max(round_ - 1, 0), 6)), 1.0)
    d = d / 2 + random.uniform(0, d / 2)
    left = deadline - asyncio.get_running_loop().time()
    await asyncio.sleep(max(min(d, left), 0))


@dataclass
class _Flight:
    body: bytes
    deadline: float
    tries: _Tries = field(default_factory=_Tries)
    fut: asyncio.Future[tuple[int, bytes]] | None = None


class Producer:
    """One writer log of a stream (``Client.producer``): it numbers its events, sends each flush
    as a batch without waiting for its ack (up to 128 batches, 8 MiB, out at once on a
    connection of its own), and tells their outcomes oldest first. Not for concurrent use."""

    def __init__(self, c: Client, stream: str, writer: str, epoch: int, next_seq: int) -> None:
        wire.check_name(stream, "stream")
        wire.check_name(writer, "writer")
        self._c, self.stream, self.writer = c, stream, writer
        self._epoch, self._next = epoch, next_seq
        #: how the batches' payloads are compressed: zstd where this install has it
        self.codec = Codec.ZSTD if wire.HAS_ZSTD else Codec.NONE
        self._pending: list[EventIn] = []
        self._bytes = 0
        self._flights: list[_Flight] = []
        self._fl_bytes = 0
        self._link: _Link | None = None
        self._refused = False
        self._asked = False
        self._home = c.preferred(stream)
        self._copies = c._copies(0)

    @property
    def epoch(self) -> int:
        return self._epoch

    @property
    def next_seq(self) -> int:
        """The sequence number the next flushed event takes."""
        return self._next

    @property
    def in_flight(self) -> int:
        """The batches flushed and not yet settled."""
        return len(self._flights)

    @property
    def full(self) -> bool:
        """Whether the buffered events make a full batch (4096 events or 1 MiB): flush."""
        return len(self._pending) >= MAX_BATCH_EVENTS or self._bytes >= MAX_PRODUCER_BYTES

    def put(self, time_us: int, key: bytes, payload: bytes) -> None:
        """Buffers an event of a compacted stream: ``key`` is its compaction key, kept as it is."""
        if len(key) > wire.MAX_KEY or len(self._pending) >= wire.MAX_EVENTS:
            raise InvalidArgument("leader0: a key over 1024 bytes, or a batch over 65536 events")
        self._pending.append(EventIn(time_us, bytes(key), bytes(payload)))
        self._bytes += len(key) + len(payload)

    def send(self, time_us: int, event_id: bytes, payload: bytes) -> None:
        """Buffers an event with its dedup id (empty: never deduplicated), sent as
        :func:`~leader0_native.wire.dedup_key` says."""
        self.put(time_us, wire.dedup_key(event_id), payload)

    def _refusal(self) -> Refused:
        return Refused(
            "leader0: a batch of this log was refused: a batch after it lies past the gap, and no "
            "reader reads it; open another producer"
        )

    async def flush(self) -> None:
        """Sends the buffered events as one batch and numbers on past them, without waiting for
        its ack; past the window's room it waits for the oldest. Raises what a batch it waited
        for raised (as :meth:`sync`)."""
        if self._refused:
            raise self._refusal()
        if not self._pending:
            return
        b = wire.encode_batch(self.stream, self.writer, self._epoch, self._next, self._pending, self.codec)
        await self._home_once()
        # (room in the window: the oldest settled first, as many as it takes)
        while self._flights and (
            len(self._flights) >= MAX_IN_FLIGHT or self._fl_bytes + len(b) + 1 > MAX_IN_FLIGHT_BYTES
        ):
            await self._settle_oldest()
        f = _Flight(bytes([self._copies]) + b, asyncio.get_running_loop().time() + self._c.append_deadline)
        self._flights.append(f)
        self._fl_bytes += len(f.body)
        self._next += len(self._pending)
        self._pending, self._bytes = [], 0
        # (behind a batch waiting for a send, none goes ahead of it on the window)
        if all(x.fut is not None for x in self._flights[:-1]):
            await self._launch(f)

    async def sync(self) -> None:
        """Waits for every batch flushed to settle, oldest first, each retried with its very bytes
        on the next node as :meth:`Client.append` retries.

        :class:`StillInFlight`: the oldest's deadline passed unsettled; it is kept, and the next
        flush or sync sends it again in its place. :class:`Refused` / :class:`OutcomeUnknown`: a
        batch was settled so, and every batch after it in its epoch with it: open another
        producer."""
        if self._refused and not self._flights:
            raise self._refusal()
        while self._flights:
            await self._settle_oldest()

    async def close(self) -> None:
        """Closes the producer's connection (what is in flight stays unsettled)."""
        if self._link is not None:
            self._link.close()
            self._link = None

    async def _home_once(self) -> None:
        """Once: the stream's nodes, and as many copies as they say, two at most. Without a dedup
        window a writer's log goes to a node of its own among them (xxh3 of stream NUL writer);
        with one, every writer's to the first, whose index meets each copy of an event."""
        if self._asked:
            return
        c = self._c
        its, total, dedup, ok = await c._readers(self.stream, c.preferred(self.stream))
        if not ok:
            return  # (asked again by the next flush)
        key = self.stream.encode() + b"\0" + self.writer.encode()
        self._home = its[0] if dedup or len(its) < 2 else its[wire.xxh3_64(key) % len(its)]
        self._copies = min(total, 2)
        self._asked = True

    def _lost(self) -> None:
        """The producer's connection gone: each batch waiting on it for its ack may be stored (it
        was sent), and is sent again alone, the same bytes."""
        if self._link is not None:
            self._link.close()
            self._link = None
        for f in self._flights:
            if f.fut is not None and not (f.fut.done() and not f.fut.cancelled() and f.fut.exception() is None):
                f.fut = None
                f.tries.unknown = True

    async def _launch(self, f: _Flight) -> None:
        """Sends a batch on the producer's connection, or leaves it to the retries of settle."""
        c = self._c
        loop = asyncio.get_running_loop()
        if self._link is None or self._link.dead is not None:
            try:
                r, w = await c._dial(self._home, loop.time() + c.rpc_timeout)
            except Leader0Error:
                self._link = None
                return
            self._link = _Link(r, w, c._addrs[self._home].text)
        try:
            f.fut = self._link.start(wire.K_APPEND, f.body)
            await asyncio.wait_for(self._link.w.drain(), c.rpc_timeout)
        except (TransportError, OSError, asyncio.TimeoutError):
            f.tries.unknown = True  # (some of it may have gone)
            f.fut = None
            self._lost()

    async def _settle_oldest(self) -> None:
        """Settles the oldest batch: its ack, else its attempts alone from the next node, the
        same bytes, till its deadline (``appendQueued``)."""
        c = self._c
        loop = asyncio.get_running_loop()
        f = self._flights[0]
        if f.fut is not None:
            try:
                kind, ack = await asyncio.wait_for(f.fut, c.rpc_timeout)
            except (asyncio.TimeoutError, Leader0Error, asyncio.CancelledError):
                f.tries.last = Timeout(f"leader0: {c._addrs[self._home].text}: no ack in time")
                self._lost()
            else:
                f.fut = None
                f.tries.attempt += 1
                settled, out = c._settle(f.tries, None, kind, ack)
                if settled:
                    return self._done(out)
        if loop.time() >= f.deadline:
            # (never answered on the window: unknown at its deadline, sent again by the next sync)
            f.deadline = loop.time() + c.append_deadline
            raise StillInFlight(f"leader0: append outcome unknown so far, sent again: {f.tries.last}", f.tries.unknown)
        out = await c._append_from(self._home + 1, f.body, f.tries, f.deadline)
        if f.tries.expired:
            f.tries.expired = False
            f.deadline = loop.time() + c.append_deadline  # (its next try's)
            raise StillInFlight(f"leader0: append outcome unknown so far, sent again: {out}", f.tries.unknown)
        self._done(out)

    def _done(self, out: Leader0Error | None) -> None:
        if out is None:
            f = self._flights.pop(0)
            self._fl_bytes -= len(f.body)
            return
        # (every batch the window holds told so: past a refused batch of its epoch, stored or
        # not, none is read: Go's gate)
        self._flights.clear()
        self._fl_bytes = 0
        self._refused = True
        raise out


class Consumer:
    """A reader of a stream, from a cursor (``Client.consumer``). Not for concurrent use."""

    def __init__(self, c: Client, stream: str, cursor: Cursor | None, group: str | None) -> None:
        self._c, self.stream, self.group = c, stream, group
        self._cursor = cursor.copy() if cursor else Cursor()
        self._node = c.preferred(stream)
        self._gen: int | None = None
        self._nodes: list[int] = []
        self._nodes_until = 0.0

    @property
    def cursor(self) -> Cursor:
        """The position past every event read (a copy)."""
        return self._cursor.copy()

    async def poll(self, max_bytes: int = 1 << 20) -> list[Event]:
        """The events past the cursor, at most about ``max_bytes`` of batches, and the cursor past
        them. None (``[]``): caught up, as enough of the stream's nodes say (one holds every
        acknowledged batch)."""
        # (a batch can hold no event for this reader, the cursor past them: read on, so an empty
        # poll still means caught up)
        while True:
            events, batches = await self._poll_once(max_bytes)
            if events or batches == 0:
                return events

    async def _poll_once(self, max_bytes: int) -> tuple[list[Event], int]:
        """One read (``Consumer.poll``): from the stream's nodes, the one read last first."""
        c = self._c
        if len(self._cursor) > wire.MAX_CURSOR_LOGS:
            raise InvalidArgument(f"leader0: a cursor of {len(self._cursor)} writer logs: more than a node reads from")
        loop = asyncio.get_running_loop()
        if not self._nodes or loop.time() >= self._nodes_until:
            self._nodes = (await c._readers(self.stream, self._node))[0]
            self._nodes_until = loop.time() + NODES_AGE
        req = wire.ctl_read_cursor(self.stream, self._cursor, max_bytes)
        need, answered = _need(len(self._nodes)), 0
        last: Leader0Error | None = None
        for i in self._nodes:
            try:
                kind, b = await c._call(i, wire.K_CONTROL, req)
            except Closed:
                raise
            except Leader0Error as e:
                last = e
                continue
            if kind not in (wire.K_BATCHES, wire.K_TIMED_BATCHES):
                last = ProtocolError(f"leader0: unexpected frame kind {kind} to a read")
                continue
            answered += 1
            try:
                events, cur, n = wire.take_batches(b, kind == wire.K_TIMED_BATCHES, self._cursor)
            except ProtocolError as e:
                self._node = i
                raise ProtocolError(f"leader0: a read's answer from {c._addrs[i].text} does not read: {e}") from None
            if n:
                self._node, self._cursor = i, cur
                return events, n
        self._nodes = []  # (a node that did not answer may be one the stream has left: asked again)
        if answered >= need:
            return [], 0
        if isinstance(last, ProtocolError):
            raise last
        raise TransportError(f"leader0: a read of {self.stream} needs {need} nodes, {answered} answered: {last}")

    async def commit(self) -> None:
        """Stores the cursor as the group's position (after what was read is made durable)."""
        c = self._c
        if self.group is None:
            raise InvalidArgument("leader0: a consumer at a cursor has no group to commit to")
        if self._gen is None:
            _, self._gen = await c._position(self.stream, self.group)
        await c._commit(self._node, self.stream, self.group, self._cursor, self._gen)


_Item = tuple[int, int, bytes] | Leader0Error


async def _pump(r: asyncio.StreamReader, q: asyncio.Queue[Any], tag: Any, why: str) -> None:
    """Reads frames into q (each with tag), then the connection's end as an error."""
    try:
        while True:
            q.put_nowait((tag, await _read_frame(r)))
    except (asyncio.IncompleteReadError, OSError, ProtocolError):
        q.put_nowait((tag, TransportError(why)))


class Tail:
    """A live feed of one stream from a cursor, on a connection of its own (``Client.tail``)."""

    def __init__(self, c: Client, stream: str, cursor: Cursor) -> None:
        self._c, self.stream, self._cursor = c, stream, cursor
        self._w: asyncio.StreamWriter | None = None
        self._task: asyncio.Task[None] | None = None
        self._q: asyncio.Queue[tuple[int, _Item]] = asyncio.Queue()
        self._id = 2

    @property
    def cursor(self) -> Cursor:
        """The position past every event given (a copy): open another tail from it, on any node,
        and nothing is lost or given twice."""
        return self._cursor.copy()

    async def _open(self) -> None:
        c = self._c
        loop = asyncio.get_running_loop()
        req = wire.ctl_subscribe(self.stream, self._cursor)
        n, first = len(c._addrs), c.preferred(self.stream)
        err: Leader0Error = NotSent("leader0: no node")
        for k in range(n):
            i = (first + k) % n
            deadline = loop.time() + c.rpc_timeout
            try:
                r, w = await c._dial(i, deadline)
            except Closed:
                raise
            except Leader0Error as e:
                err = e
                continue
            try:
                w.write(wire.encode_frame(wire.K_SUBSCRIBE, self._id, req))
                kind, rid, body = await asyncio.wait_for(_read_frame(r), max(deadline - loop.time(), 0.001))
            except (asyncio.TimeoutError, asyncio.IncompleteReadError, OSError, ProtocolError) as e:
                _close_writer(w)
                err = TransportError(f"leader0: the tail of {self.stream} on {c._addrs[i].text}: {e!r}")
                continue
            # (the node's confirmation: an empty push; anything else its refusal)
            if rid == self._id and kind == wire.K_PUSH and not body:
                self._w = w
                self._task = loop.create_task(
                    _pump(r, self._q, 0, f"leader0: the tail of {self.stream} ended: its connection closed")
                )
                return
            _close_writer(w)
            err = RemoteError(f"leader0: {c._addrs[i].text} refused the tail of {self.stream}: {_text(body)}")
        raise err

    async def next(self, timeout: float | None = None) -> list[Event]:
        """Waits up to ``timeout`` seconds (None: for ever) for events past the tail's cursor, and
        moves it past them. ``[]``: none yet, the tail open still. Any error ends the tail: open
        another from :attr:`cursor`."""
        if self._w is None:
            raise Closed(f"leader0: the tail of {self.stream} is closed")
        loop = asyncio.get_running_loop()
        until = None if timeout is None else loop.time() + timeout
        while True:
            try:
                if until is None:
                    _, item = await self._q.get()
                else:
                    _, item = await asyncio.wait_for(self._q.get(), max(until - loop.time(), 0))
            except asyncio.TimeoutError:
                return []
            if isinstance(item, Leader0Error):
                self._end()
                raise item
            kind, rid, body = item
            if rid != self._id:
                continue
            if kind != wire.K_PUSH:
                self._end()
                raise RemoteError(f"leader0: the tail of {self.stream} ended: {_text(body)}")
            try:  # (a push is one raw batch)
                events, self._cursor, _ = wire.take_batches(len(body).to_bytes(4, "little") + body, False, self._cursor)
            except ProtocolError as e:
                self._end()
                raise ProtocolError(f"leader0: a push of the tail of {self.stream} does not read: {e}") from None
            if events:
                return events

    def __aiter__(self) -> AsyncIterator[list[Event]]:
        return self._iter()

    async def _iter(self) -> AsyncIterator[list[Event]]:
        while True:
            yield await self.next()

    def _end(self) -> None:
        if self._task is not None:
            self._task.cancel()
        if self._w is not None:
            _close_writer(self._w)
        self._w = None

    async def close(self) -> None:
        self._end()

    async def __aenter__(self) -> Tail:
        return self

    async def __aexit__(self, t: type[BaseException] | None, v: BaseException | None, tb: TracebackType | None) -> None:
        await self.close()


@dataclass
class _Part:
    node: int  # (the preferred node of its streams: where it was asked to open)
    w: asyncio.StreamWriter
    task: asyncio.Task[None]
    rid: int = 2


class Follow:
    """A live feed of a set of streams (``Client.follow``), changed while it runs."""

    def __init__(self, c: Client) -> None:
        self._c = c
        self._parts: list[_Part] = []
        self._routes: dict[str, int] = {}  # (each stream added, to its part: its changes go there)
        self._members: set[str] = set()
        self._ended = False
        self._q: asyncio.Queue[tuple[int, _Item]] = asyncio.Queue()

    @property
    def members(self) -> list[str]:
        """The feed's set as its answers so far say, sorted."""
        return sorted(self._members)

    async def _part(self, node: int, add: Sequence[str]) -> None:
        """Opens a part for ``node``'s streams ``add`` there, or on the next node that takes it."""
        c = self._c
        loop = asyncio.get_running_loop()
        req = wire.ctl_subscribe_many(add, [])
        n = len(c._addrs)
        err: Leader0Error = NotSent("leader0: no node took the feed")
        for k in range(n):
            i = (node + k) % n
            deadline = loop.time() + c.rpc_timeout
            try:
                r, w = await c._dial(i, deadline)
                w.write(wire.encode_frame(wire.K_SUBSCRIBE_MANY, 2, req))
                await asyncio.wait_for(w.drain(), max(deadline - loop.time(), 0.001))
            except Closed:
                raise
            except (Leader0Error, OSError, asyncio.TimeoutError) as e:
                err = e if isinstance(e, Leader0Error) else TransportError(f"leader0: {c._addrs[i].text}: {e!r}")
                continue
            p = len(self._parts)
            why = f"leader0: the feed ended: its connection to {c._addrs[i].text} closed"
            self._parts.append(_Part(node, w, loop.create_task(_pump(r, self._q, p, why))))
            for s in add:
                self._routes[s] = p
            return
        raise err

    async def change(self, add: Sequence[str] = (), remove: Sequence[str] = ()) -> None:
        """Adds and removes streams (removes first, per node); :meth:`next` gives its answer's
        parts."""
        if self._ended:
            raise Closed("leader0: the feed ended")  # (a part opened now would outlive it)
        for s in add:
            wire.check_name(s)
        c = self._c
        # per node: its streams' removes (any part answers one that is no member) and adds (a
        # stream's part, else its preferred node's)
        for node in range(len(c._addrs)):
            part = next((p for p, x in enumerate(self._parts) if x.node == node), None)

            def here(s: str, adding: bool, node: int = node) -> bool:
                if s in self._routes:
                    return self._parts[self._routes[s]].node == node
                return (c.preferred(s) if adding else self._parts[0].node) == node

            r = [s for s in remove if here(s, False)]
            a = [s for s in add if here(s, True)]
            if not a and not r:
                continue
            if part is None:
                if a:
                    await self._part(node, a)
                continue
            pt = self._parts[part]
            try:
                pt.w.write(wire.encode_frame(wire.K_SUBSCRIBE_MANY, pt.rid, wire.ctl_subscribe_many(a, r)))
                await asyncio.wait_for(pt.w.drain(), c.rpc_timeout)
            except (OSError, asyncio.TimeoutError):
                self._end()
                raise TransportError(
                    f"leader0: a change of the feed: its connection to {c._addrs[pt.node].text} closed"
                ) from None
            for s in a:
                self._routes[s] = part

    async def next(self, timeout: float | None = None) -> list[Event] | Changed | None:
        """Waits up to ``timeout`` seconds (None: for ever) for the next batch of one stream's
        events, or a part of a change's answer. None: neither yet. Any error ends the feed: open
        another with its members."""
        if self._ended:
            raise Closed("leader0: the feed ended")
        loop = asyncio.get_running_loop()
        until = None if timeout is None else loop.time() + timeout
        while True:
            try:
                if until is None:
                    p, item = await self._q.get()
                else:
                    p, item = await asyncio.wait_for(self._q.get(), max(until - loop.time(), 0))
            except asyncio.TimeoutError:
                return None
            if isinstance(item, Leader0Error):
                self._end()
                raise item
            kind, rid, body = item
            if rid != self._parts[p].rid:
                continue
            if kind == wire.K_PUSH:
                try:
                    b = wire.decode_batch(body)
                except Leader0Error as e:
                    self._end()
                    raise ProtocolError(f"leader0: a push of the feed does not read: {e}") from None
                if b.events:
                    return b.events
                continue
            try:
                if kind != wire.K_CONTROL_RESP:
                    raise (RemoteError if kind == wire.K_ERROR else ProtocolError)(
                        f"leader0: the feed ended: {_text(body)}"
                    )
                ch = _changed(wire.parse_json(body))
            except Leader0Error:
                self._end()
                raise
            self._members -= set(ch.removed)
            self._members |= set(ch.added)
            return ch

    def _end(self) -> None:
        self._ended = True
        for p in self._parts:
            p.task.cancel()
            _close_writer(p.w)

    async def close(self) -> None:
        self._end()

    async def __aenter__(self) -> Follow:
        return self

    async def __aexit__(self, t: type[BaseException] | None, v: BaseException | None, tb: TracebackType | None) -> None:
        await self.close()


def _changed(d: Any) -> Changed:
    bad = ProtocolError("leader0: a change's answer that does not read")
    if not isinstance(d, dict):
        raise bad

    def strings(v: Any) -> list[str]:
        if v is None:
            return []
        if not isinstance(v, list) or not all(isinstance(x, str) for x in v):
            raise bad
        return v

    refused = d.get("refused") or []
    if not isinstance(refused, list) or not all(
        isinstance(e, list) and len(e) == 2 and isinstance(e[0], str) and isinstance(e[1], str) for e in refused
    ):
        raise bad
    return Changed(strings(d.get("added")), strings(d.get("removed")), [(e[0], e[1]) for e in refused])


class Owner:
    """An owned stream's owner at one epoch, on the node that runs it (``Client.own``): one owner
    a stream numbers its events densely, and one that takes over fences the one before. Not for
    concurrent use.

    An append refused (:class:`OwnerRefused`, :class:`OwnerAnswer`) stored nothing. An append its
    node took and did not answer, or answered unknown, is :class:`OutcomeUnknown`, as every append
    of the owner after it: take over again, and read (darkfiber#965). One that reached no node
    (:class:`NotSent`) did nothing."""

    def __init__(self, c: Client, node: int, stream: str, epoch: int, length: int, ckpt: int | None) -> None:
        self._c, self._node, self.stream = c, node, stream
        self._epoch, self._len, self._ckpt = epoch, length, ckpt
        self._poisoned = False

    @property
    def epoch(self) -> int:
        return self._epoch

    @property
    def len(self) -> int:
        """The sequence number the next event takes: every one below it is acknowledged."""
        return self._len

    @property
    def checkpoint_seq(self) -> int | None:
        """The latest checkpoint's sequence number the owner knows: None if none."""
        return self._ckpt

    def _head(self, op: str, **kw: Any) -> dict[str, Any]:
        return {"op": op, "stream": self.stream, "epoch": self._epoch, **kw}

    async def _append(self, events: Sequence[EventIn], ckpt: bool) -> int:
        if self._poisoned:
            raise OutcomeUnknown("leader0: an earlier append's outcome is unknown: take over again")
        b = wire.encode_batch(self.stream, OWNER_WRITER, self._epoch, self._len, events)
        # (the number it expects: a batch sent again after a lost answer is stored there or not at
        # all, crates/models/src/owner_rpc.rs rule expect_seq)
        head = self._head("append", expect=self._len, ckpt=ckpt)
        self._poisoned = True
        try:
            _, h, _ = await self._c._owner(self._node, head, b)
        except (OwnerRefused, OwnerAnswer, NotSent):
            self._poisoned = False  # (refused, or sent nowhere: nothing stored)
            raise
        except OutcomeUnknown:
            raise
        except Leader0Error as e:
            raise OutcomeUnknown(f"leader0: an owner's append its node took and did not answer: {e}") from e
        if h["is"] != "stored" or not wire.is_u64(h.get("seq")):
            raise ProtocolError("leader0: unexpected answer to an owner's append")
        seq = int(h["seq"])
        self._len, self._poisoned = seq + len(events), False
        if ckpt:
            self._ckpt = seq
        return seq

    async def append(self, events: Sequence[OwnedEvent]) -> int:
        """Appends events at the next sequence numbers: the first's, once a majority of the
        stream's nodes hold the log through it."""
        return await self._append([EventIn(e.time_us, b"", bytes(e.payload)) for e in events], False)

    async def checkpoint(self, time_us: int, state: Any) -> int:
        """Appends a checkpoint of ``state`` (a JSON value): once acknowledged the stream's latest,
        handed to the next owner. Its sequence number."""
        try:
            p = wire.encode_control_event(wire.ControlEvent("checkpoint", state=state))
        except (TypeError, ValueError):
            raise InvalidArgument("leader0: a checkpoint's state is a JSON value") from None
        return await self._append([EventIn(time_us, b"", p)], True)

    async def handoff(self, time_us: int, to: str, note: str) -> int:
        """Appends a handoff to ``to`` with ``note`` (advisory: it fences no one). Its number."""
        p = wire.encode_control_event(wire.ControlEvent("handoff", from_epoch=self._epoch, to=to, note=note))
        return await self._append([EventIn(time_us, b"", p)], False)

    async def read(self, from_seq: int = 0, max_bytes: int = 1 << 20) -> list[Event]:
        """The log's events from sequence number ``from_seq``, about ``max_bytes`` of them at most."""
        _, h, tail = await self._c._owner(self._node, self._head("read", **{"from": from_seq, "max_bytes": max_bytes}))
        if h["is"] != "events":
            raise ProtocolError("leader0: unexpected answer to an owner's read")
        return wire.decode_batch(tail).events if tail else []  # (one batch, raw: crates/node/src/owner.rs)

    async def told(self) -> None:
        """Tells every node what the owner knows acknowledged (best effort, half a second at most):
        a reader of each node that answered then reads through its last append."""
        with contextlib.suppress(Leader0Error):
            await self._c._owner(self._node, self._head("current", told=True))

    async def _control(self) -> dict[str, Any]:
        _, h, _ = await self._c._owner(self._node, self._head("control"))
        if h["is"] != "control":
            raise ProtocolError("leader0: unexpected answer to an owner's control")
        return h

    async def read_checkpoint(self) -> tuple[int, Any] | None:
        """The latest checkpoint: its number and state; None if none."""
        ck = (await self._control()).get("ckpt")
        if ck is None:
            return None
        if not (isinstance(ck, list) and len(ck) == 2 and wire.is_u64(ck[0])):
            raise ProtocolError("leader0: an owner's checkpoint that does not read")
        return int(ck[0]), ck[1]

    async def last_handoff(self) -> Handoff | None:
        """The stream's last event if a handoff: None if none."""
        h = (await self._control()).get("handoff")
        if h is None:
            return None
        if not (
            isinstance(h, list)
            and len(h) == 4
            and wire.is_u64(h[0])
            and wire.is_u64(h[1])
            and isinstance(h[2], str)
            and isinstance(h[3], str)
        ):
            raise ProtocolError("leader0: an owner's handoff that does not read")
        return Handoff(int(h[0]), int(h[1]), h[2], h[3])
