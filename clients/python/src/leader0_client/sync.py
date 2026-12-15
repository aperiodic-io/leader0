"""The client, blocking: the C and Go SDKs' shape. Each sync :class:`Client` runs the asyncio
client on an event loop of its own, one call at a time; give each thread its own client (a node
serves many connections). Every call, argument and error is the asyncio client's."""

from __future__ import annotations

import asyncio
from collections.abc import Coroutine, Sequence
from types import TracebackType
from typing import Any, TypeVar

from . import client as _a
from . import owner as _o
from . import producer as _p
from . import reader as _r
from .client import BatchIn
from .codec import Codec, Cursor, Event, EventIn
from .errors import Closed, Leader0Error
from .owner import Handoff, OwnedEvent
from .reader import Changed, Start

T = TypeVar("T")

__all__ = [
    "BatchIn",
    "Changed",
    "Client",
    "Consumer",
    "Follow",
    "Handoff",
    "OwnedEvent",
    "Owner",
    "Producer",
    "Start",
    "Tail",
]


class _Loop:
    def __init__(self) -> None:
        self.loop = asyncio.new_event_loop()

    def run(self, c: Coroutine[Any, Any, T]) -> T:
        if self.loop.is_closed():
            c.close()
            raise Closed("leader0: client closed")
        return self.loop.run_until_complete(c)

    def close(self) -> None:
        """Ends what still runs on the loop (producers', tails' and feeds' readers), as
        asyncio.run does, and closes it."""

        async def end() -> None:
            tasks = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
            for t in tasks:
                t.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

        self.loop.run_until_complete(end())
        self.loop.run_until_complete(self.loop.shutdown_asyncgens())
        self.loop.close()


class Client:
    """:class:`leader0_client.Client`, blocking."""

    def __init__(self, nodes: Sequence[str], token: str, **options: Any) -> None:
        self._l = _Loop()
        self._c = _a.Client(nodes, token, **options)

    def __enter__(self) -> Client:
        return self

    def __exit__(self, t: type[BaseException] | None, v: BaseException | None, tb: TracebackType | None) -> None:
        self.close()

    def close(self) -> None:
        if not self._l.loop.is_closed():
            self._l.run(self._c.close())
            self._l.close()

    def preferred(self, stream: str) -> int:
        return self._c.preferred(stream)

    def append(
        self,
        stream: str,
        writer: str,
        epoch: int,
        first_seq: int,
        events: Sequence[EventIn],
        codec: Codec = Codec.NONE,
        copies: int = 0,
    ) -> None:
        self._l.run(self._c.append(stream, writer, epoch, first_seq, events, codec, copies))

    def append_many(
        self, batches: Sequence[BatchIn], codec: Codec = Codec.NONE, copies: int = 0
    ) -> list[Leader0Error | None]:
        return self._l.run(self._c.append_many(batches, codec, copies))

    def producer(self, stream: str, writer: str, *, epoch: int | None = None, next_seq: int = 0) -> Producer:
        return Producer(self._l, self._c.producer(stream, writer, epoch=epoch, next_seq=next_seq))

    def consumer(
        self, stream: str, group: str | None = None, start: Start = Start.BEGINNING, *, time_ms: int = 0
    ) -> Consumer:
        return Consumer(self._l, self._l.run(self._c.consumer(stream, group, start, time_ms=time_ms)))

    def consumer_at(self, stream: str, cursor: Cursor | None) -> Consumer:
        return Consumer(self._l, self._c.consumer_at(stream, cursor))

    def position(self, stream: str, group: str) -> Cursor | None:
        return self._l.run(self._c.position(stream, group))

    def rewind(self, stream: str, group: str, cursor: Cursor | None) -> None:
        self._l.run(self._c.rewind(stream, group, cursor))

    def tail(self, stream: str, cursor: Cursor | None = None) -> Tail:
        return Tail(self._l, self._l.run(self._c.tail(stream, cursor)))

    def follow(self, streams: Sequence[str]) -> Follow:
        return Follow(self._l, self._l.run(self._c.follow(streams)))

    def latest(self, stream: str) -> list[tuple[bytes, bytes]]:
        return self._l.run(self._c.latest(stream))

    def streams(self, prefix: str = "") -> list[str]:
        return self._l.run(self._c.streams(prefix))

    def delete(self, stream: str) -> int:
        return self._l.run(self._c.delete(stream))

    def deleted_below(self, stream: str) -> int:
        return self._l.run(self._c.deleted_below(stream))

    def own(self, stream: str) -> Owner:
        return Owner(self._l, self._l.run(self._c.own(stream)))

    def takeover(self, stream: str, epoch: int) -> Owner:
        return Owner(self._l, self._l.run(self._c.takeover(stream, epoch)))


class Producer:
    """:class:`leader0_client.Producer`, blocking."""

    def __init__(self, loop: _Loop, p: _p.Producer) -> None:
        self._l, self._p = loop, p

    epoch = property(lambda self: self._p.epoch)
    next_seq = property(lambda self: self._p.next_seq)
    in_flight = property(lambda self: self._p.in_flight)
    full = property(lambda self: self._p.full)

    @property
    def codec(self) -> Codec:
        return self._p.codec

    @codec.setter
    def codec(self, c: Codec) -> None:
        self._p.codec = c

    def send(self, time_us: int, event_id: bytes, payload: bytes) -> None:
        self._p.send(time_us, event_id, payload)

    def put(self, time_us: int, key: bytes, payload: bytes) -> None:
        self._p.put(time_us, key, payload)

    def flush(self) -> None:
        self._l.run(self._p.flush())

    def sync(self) -> None:
        self._l.run(self._p.sync())

    def close(self) -> None:
        self._l.run(self._p.close())


class Consumer:
    """:class:`leader0_client.Consumer`, blocking."""

    def __init__(self, loop: _Loop, r: _r.Consumer) -> None:
        self._l, self._r = loop, r

    @property
    def cursor(self) -> Cursor:
        return self._r.cursor

    def poll(self, max_bytes: int = 1 << 20) -> list[Event]:
        return self._l.run(self._r.poll(max_bytes))

    def commit(self) -> None:
        self._l.run(self._r.commit())


class Tail:
    """:class:`leader0_client.Tail`, blocking."""

    def __init__(self, loop: _Loop, t: _r.Tail) -> None:
        self._l, self._t = loop, t

    @property
    def cursor(self) -> Cursor:
        return self._t.cursor

    def next(self, timeout: float | None = None) -> list[Event]:
        return self._l.run(self._t.next(timeout))

    def close(self) -> None:
        self._l.run(self._t.close())

    def __enter__(self) -> Tail:
        return self

    def __exit__(self, t: type[BaseException] | None, v: BaseException | None, tb: TracebackType | None) -> None:
        self.close()


class Follow:
    """:class:`leader0_client.Follow`, blocking."""

    def __init__(self, loop: _Loop, f: _r.Follow) -> None:
        self._l, self._f = loop, f

    @property
    def members(self) -> list[str]:
        return self._f.members

    def change(self, add: Sequence[str] = (), remove: Sequence[str] = ()) -> None:
        self._l.run(self._f.change(add, remove))

    def next(self, timeout: float | None = None) -> list[Event] | Changed | None:
        return self._l.run(self._f.next(timeout))

    def close(self) -> None:
        self._l.run(self._f.close())

    def __enter__(self) -> Follow:
        return self

    def __exit__(self, t: type[BaseException] | None, v: BaseException | None, tb: TracebackType | None) -> None:
        self.close()


class Owner:
    """:class:`leader0_client.Owner`, blocking."""

    def __init__(self, loop: _Loop, o: _o.Owner) -> None:
        self._l, self._o = loop, o

    epoch = property(lambda self: self._o.epoch)
    len = property(lambda self: self._o.len)
    checkpoint_seq = property(lambda self: self._o.checkpoint_seq)

    def append(self, events: Sequence[OwnedEvent]) -> int:
        return self._l.run(self._o.append(events))

    def checkpoint(self, time_us: int, state: Any) -> int:
        return self._l.run(self._o.checkpoint(time_us, state))

    def handoff(self, time_us: int, to: str, note: str) -> int:
        return self._l.run(self._o.handoff(time_us, to, note))

    def read(self, from_seq: int = 0, max_bytes: int = 1 << 20) -> list[Event]:
        return self._l.run(self._o.read(from_seq, max_bytes))

    def told(self) -> None:
        self._l.run(self._o.told())

    def read_checkpoint(self) -> tuple[int, Any] | None:
        return self._l.run(self._o.read_checkpoint())

    def last_handoff(self) -> Handoff | None:
        return self._l.run(self._o.last_handoff())
