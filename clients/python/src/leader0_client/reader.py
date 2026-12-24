"""The reader layer (clients/ARCHITECTURE.md): a consumer (poll, commit, from a Start), caught up
only when a quorum says so (R11), its cursor moved past whole batches and not by a damaged answer
(R12); a tail from a cursor, reopened from it on any node with nothing lost or repeated (R13); a
follow of a set of streams."""

from __future__ import annotations

import asyncio
import enum
from collections.abc import AsyncIterator, Sequence
from dataclasses import dataclass, field
from types import TracebackType
from typing import TYPE_CHECKING, Any

from . import codec
from .codec import Cursor, Event
from .connection import Item, close_writer, pump, read_frame, text
from .errors import (
    Closed,
    InvalidArgument,
    Leader0Error,
    NotSent,
    ProtocolError,
    RemoteError,
    TransportError,
)

if TYPE_CHECKING:
    from .mesh import Mesh


NODES_AGE = 10.0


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
class Changed:
    """A part of a feed's change's answer: the streams added, removed, and refused with why."""

    added: list[str] = field(default_factory=list)
    removed: list[str] = field(default_factory=list)
    refused: list[tuple[str, str]] = field(default_factory=list)


class Consumer:
    """A reader of a stream, from a cursor (``Client.consumer``). Not for concurrent use."""

    def __init__(self, c: Mesh, stream: str, cursor: Cursor | None, group: str | None) -> None:
        self._c, self.stream, self.group = c, stream, group
        self._cursor = cursor.copy() if cursor else Cursor()
        self._node = c.preferred(stream)
        self._gen: int | None = None
        self._nodes: list[int] = []
        self._known = 0  # how many of them, the first, the stream's nodes name
        self._need = 1  # how many of them must answer
        self._short = ""  # what an error says of nodes this client was not given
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
        if len(self._cursor) > codec.MAX_CURSOR_LOGS:
            raise InvalidArgument(f"leader0: a cursor of {len(self._cursor)} writer logs: more than a node reads from")
        loop = asyncio.get_running_loop()
        asked = not self._nodes or loop.time() >= self._nodes_until
        if asked:
            its, total, _, ok = await c._readers(self.stream, self._node)
            self._known = len(its) if ok else 0
            self._nodes, self._need, self._short = c._quorum(its, total)
            self._nodes_until = loop.time() + NODES_AGE
        req = codec.ctl_read_cursor(self.stream, self._cursor, max_bytes)
        need, answered = self._need, 0
        last: Leader0Error | None = None
        for at, i in enumerate(self._nodes):
            if at >= self._known and answered >= need:
                break  # (the client's others: asked only for want of the stream's own)
            try:
                kind, b = await c._call(i, codec.K_CONTROL, req)
            except Closed:
                raise
            except Leader0Error as e:
                last = e
                continue
            if kind not in (codec.K_BATCHES, codec.K_TIMED_BATCHES):
                last = ProtocolError(f"leader0: unexpected frame kind {kind} to a read")
                continue
            answered += 1
            try:
                events, cur, n = codec.take_batches(b, kind == codec.K_TIMED_BATCHES, self._cursor)
            except ProtocolError as e:
                self._node = i
                raise ProtocolError(f"leader0: a read's answer from {c._addrs[i].text} does not read: {e}") from None
            if n:
                self._node, self._cursor = i, cur
                return events, n
        # (the next read asks where the stream is. Caught up by nodes it was told of before this read,
        # it reads on, by one batch: the stream may be on more by now, and one of these be enough
        # without an acknowledged batch, ListChange rule asks_again in crates/models/src/lists.rs)
        self._nodes = []
        if answered >= need:
            return [], 0 if asked else 1
        if isinstance(last, ProtocolError):
            raise last
        raise TransportError(
            f"leader0: a read of {self.stream} needs {need} nodes, {answered} answered{self._short}: {last}"
        )

    async def commit(self) -> None:
        """Stores the cursor as the group's position (after what was read is made durable)."""
        c = self._c
        if self.group is None:
            raise InvalidArgument("leader0: a consumer at a cursor has no group to commit to")
        if self._gen is None:
            _, self._gen = await c._position(self.stream, self.group)
        await c._commit(self._node, self.stream, self.group, self._cursor, self._gen)


class Tail:
    """A live feed of one stream from a cursor, on a connection of its own (``Client.tail``)."""

    def __init__(self, c: Mesh, stream: str, cursor: Cursor) -> None:
        self._c, self.stream, self._cursor = c, stream, cursor
        self._w: asyncio.StreamWriter | None = None
        self._task: asyncio.Task[None] | None = None
        self._q: asyncio.Queue[tuple[int, Item]] = asyncio.Queue()
        self._id = 2

    @property
    def cursor(self) -> Cursor:
        """The position past every event given (a copy): open another tail from it, on any node,
        and nothing is lost or given twice."""
        return self._cursor.copy()

    async def _open(self) -> None:
        c = self._c
        loop = asyncio.get_running_loop()
        req = codec.ctl_subscribe(self.stream, self._cursor)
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
                w.write(codec.encode_frame(codec.K_SUBSCRIBE, self._id, req))
                kind, rid, body = await asyncio.wait_for(read_frame(r), max(deadline - loop.time(), 0.001))
            except (asyncio.TimeoutError, asyncio.IncompleteReadError, OSError, ProtocolError) as e:
                close_writer(w)
                err = TransportError(f"leader0: the tail of {self.stream} on {c._addrs[i].text}: {e!r}")
                continue
            # (the node's confirmation: an empty push; anything else its refusal)
            if rid == self._id and kind == codec.K_PUSH and not body:
                self._w = w
                self._task = loop.create_task(
                    pump(r, self._q, 0, f"leader0: the tail of {self.stream} ended: its connection closed")
                )
                return
            close_writer(w)
            err = RemoteError(f"leader0: {c._addrs[i].text} refused the tail of {self.stream}: {text(body)}")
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
            if kind != codec.K_PUSH:
                self._end()
                raise RemoteError(f"leader0: the tail of {self.stream} ended: {text(body)}")
            try:  # (a push is one raw batch)
                events, self._cursor, _ = codec.take_batches(
                    len(body).to_bytes(4, "little") + body, False, self._cursor
                )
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
            close_writer(self._w)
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

    def __init__(self, c: Mesh) -> None:
        self._c = c
        self._parts: list[_Part] = []
        self._routes: dict[str, int] = {}  # (each stream added, to its part: its changes go there)
        self._members: set[str] = set()
        self._ended = False
        self._q: asyncio.Queue[tuple[int, Item]] = asyncio.Queue()

    @property
    def members(self) -> list[str]:
        """The feed's set as its answers so far say, sorted."""
        return sorted(self._members)

    async def _part(self, node: int, add: Sequence[str]) -> None:
        """Opens a part for ``node``'s streams ``add`` there, or on the next node that takes it."""
        c = self._c
        loop = asyncio.get_running_loop()
        req = codec.ctl_subscribe_many(add, [])
        n = len(c._addrs)
        err: Leader0Error = NotSent("leader0: no node took the feed")
        for k in range(n):
            i = (node + k) % n
            deadline = loop.time() + c.rpc_timeout
            try:
                r, w = await c._dial(i, deadline)
                w.write(codec.encode_frame(codec.K_SUBSCRIBE_MANY, 2, req))
                await asyncio.wait_for(w.drain(), max(deadline - loop.time(), 0.001))
            except Closed:
                raise
            except (Leader0Error, OSError, asyncio.TimeoutError) as e:
                err = e if isinstance(e, Leader0Error) else TransportError(f"leader0: {c._addrs[i].text}: {e!r}")
                continue
            p = len(self._parts)
            why = f"leader0: the feed ended: its connection to {c._addrs[i].text} closed"
            self._parts.append(_Part(node, w, loop.create_task(pump(r, self._q, p, why))))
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
            codec.check_name(s)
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
                pt.w.write(codec.encode_frame(codec.K_SUBSCRIBE_MANY, pt.rid, codec.ctl_subscribe_many(a, r)))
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
            if kind == codec.K_PUSH:
                try:
                    b = codec.decode_batch(body)
                except Leader0Error as e:
                    self._end()
                    raise ProtocolError(f"leader0: a push of the feed does not read: {e}") from None
                if b.events:
                    return b.events
                continue
            try:
                if kind != codec.K_CONTROL_RESP:
                    raise (RemoteError if kind == codec.K_ERROR else ProtocolError)(
                        f"leader0: the feed ended: {text(body)}"
                    )
                ch = _changed(codec.parse_json(body))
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
            close_writer(p.w)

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
