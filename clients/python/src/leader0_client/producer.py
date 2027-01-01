"""The producer layer (clients/ARCHITECTURE.md): one writer log (stream, writer, epoch), its
events numbered; a batch's identity is (stream, writer, epoch, first_seq) and a retry carries its
very bytes (R1); a window of 128 batches out; outcomes told oldest first, the oldest unsettled
at its deadline StillInFlight and sent again, a refusal ending the epoch (R9), the producer going
on in a new one past the newest its writer's nodes fence below (R18)."""

from __future__ import annotations

import asyncio
import itertools
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, NoReturn

from . import codec
from .codec import Codec, EventIn
from .connection import Link, Request
from .errors import (
    Closed,
    InvalidArgument,
    Leader0Error,
    OutcomeUnknown,
    Refused,
    StillInFlight,
    Timeout,
    TransportError,
)
from .follow import Home, Out
from .mesh import Tries

if TYPE_CHECKING:
    from .mesh import Mesh


MAX_BATCH_EVENTS = 4096


MAX_PRODUCER_BYTES = 1 << 20


#: the batches a producer keeps waiting for their acks, and their bytes (Go's MaxInFlight)
MAX_IN_FLIGHT = 128


MAX_IN_FLIGHT_BYTES = 8 * MAX_PRODUCER_BYTES


@dataclass
class _Flight:
    body: bytes
    deadline: float
    tries: Tries = field(default_factory=Tries)
    fut: Request | None = None
    began: float | None = None  # when it was first waited for as the oldest
    out: Out | None = None  # (its home sends it, where nodes name their leader)


class Producer:
    """One writer log of a stream (``Client.producer``): it numbers its events, sends each flush
    as a batch without waiting for its ack (up to 128 batches, 8 MiB, out at once on a
    connection of its own; where nodes name their leader, on the client's, from its home:
    follow.Home), and tells their outcomes oldest first. Not for concurrent use."""

    def __init__(self, c: Mesh, stream: str, writer: str, epoch: int, next_seq: int) -> None:
        codec.check_name(stream, "stream")
        codec.check_name(writer, "writer")
        self._c, self.stream, self.writer = c, stream, writer
        self._epoch, self._next = epoch, next_seq
        #: how the batches' payloads are compressed: zstd where this install has it
        self.codec = Codec.ZSTD if codec.HAS_ZSTD else Codec.NONE
        self._pending: list[EventIn] = []
        self._bytes = 0
        self._flights: list[_Flight] = []
        self._fl_bytes = 0
        self._link: Link | None = None
        self._asked = False
        self._home = c.preferred(stream)
        self._at = self._home  # the node the connection is to
        self._moves = Home(c, stream, self._home, self)
        self._shut = False  # closed, and nothing sent since: the node it was connected to did not fail
        self._copies = c._copies(0)
        self._untold: Leader0Error | None = None  # what ended the last epoch, until a call raised it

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
        if len(key) > codec.MAX_KEY or len(self._pending) >= codec.MAX_EVENTS:
            raise InvalidArgument("leader0: a key over 1024 bytes, or a batch over 65536 events")
        self._pending.append(EventIn(time_us, bytes(key), bytes(payload)))
        self._bytes += len(key) + len(payload)

    def send(self, time_us: int, event_id: bytes, payload: bytes) -> None:
        """Buffers an event with its dedup id (empty: never deduplicated), sent as
        :func:`~leader0_client.codec.dedup_key` says."""
        self.put(time_us, codec.dedup_key(event_id), payload)

    async def flush(self) -> None:
        """Sends the buffered events as one batch and numbers on past them, without waiting for
        its ack; past the window's room it waits for the oldest. Raises what a batch it waited
        for raised (as :meth:`sync`)."""
        if self._untold is not None:
            self._raise(self._untold)
        if not self._pending:
            return
        n = len(self._pending)
        b = codec.encode_batch(self.stream, self.writer, self._epoch, self._next, self._pending, self.codec)
        await self._home_once()
        # (room in the window: the oldest settled first, as many as it takes)
        while self._flights and (
            len(self._flights) >= MAX_IN_FLIGHT or self._fl_bytes + len(b) + 1 > MAX_IN_FLIGHT_BYTES
        ):
            await self._settle_oldest()
        f = _Flight(bytes([self._copies]) + b, asyncio.get_running_loop().time() + self._c.append_deadline)
        self._flights.append(f)
        self._fl_bytes += len(f.body)
        # (only the events in this batch: one sent while it waited stays for the next flush)
        sent, self._pending = self._pending[:n], self._pending[n:]
        self._next += len(sent)
        self._bytes -= sum(len(e.key) + len(e.payload) for e in sent)
        if self._c._follow.leads() or self._moves.out:
            self._move()
        # (behind a batch waiting for a send, none goes ahead of it on the window)
        elif all(x.fut is not None or x.out is not None for x in self._flights[:-1]):
            await self._launch(f)

    async def sync(self) -> None:
        """Flushes what is buffered, then waits for every batch sent to settle, oldest first, each
        retried with its very bytes on the next node as :meth:`Client.append` retries.

        :class:`StillInFlight`: the oldest's deadline passed unsettled; it is kept, and the next
        flush or sync sends it again in its place. :class:`Refused` / :class:`OutcomeUnknown`: a
        batch was settled so, and every batch after it in its epoch with it (none of those is
        sent again: those events are lost unless sent again, this sync's own flush included); the
        producer goes on in a new epoch (:meth:`_next_epoch`), numbering from 0, the events still
        buffered (a flush that raised waiting for room) kept for it."""
        await self.flush()
        while self._flights:
            await self._settle_oldest()

    async def close(self) -> None:
        """Closes the producer's connection (what is in flight stays unsettled)."""
        for f in self._flights:
            if f.out is not None and not f.out.told.done():
                f.out = None
        self._moves.end(None)
        self._lost()
        self._shut = True

    async def _home_once(self) -> None:
        """Once: the stream's nodes, and as many copies as they say, two at most. Without a dedup
        window a writer's log goes to a node of its own among them (xxh3 of stream NUL writer);
        with one, every writer's to the first, whose index meets each copy of an event. Where nodes
        name their leader, to the first they list, whatever the writer (R21, rule 1)."""
        if self._asked:
            return
        c = self._c
        start = c.preferred(self.stream)
        try:
            asked, d = await c._follow.where(self.stream, start)
        except Closed:
            raise
        except Leader0Error:
            asked, d = start, {}
        its, total, dedup, ok = c._its(start, asked, d)
        if total:  # (by whatever names; what a node said stands while none says)
            self._copies = min(total, 2)
        first = c._follow.member(asked, d["nodes"][0]) if total and c._follow.leads() else None
        if not ok and first is None:
            return  # (asked again by the next flush)
        key = self.stream.encode() + b"\0" + self.writer.encode()
        self._home = its[0] if dedup or len(its) < 2 else its[codec.xxh3_64(key) % len(its)]
        if not self._moves.out and not self._moves.count:  # (else its appends have a home already)
            # (the first the node lists, unless the home stored one of its own: rules 1 and 6)
            self._moves.begin(self._home if first is None else self._moves.listed(first))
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

    def _move(self) -> None:
        """Has the producer's home send the batches it does not yet, those out on the producer's
        connection waited for there too, in their order."""
        # (behind those it has, but where the producer was closed: then those told are in between)
        last = itertools.takewhile(lambda f: f.out is None or self._shut, reversed(self._flights))
        mine = [f for f in last if f.out is None][::-1]
        self._shut = False
        if any(f.fut is not None for f in mine):
            link = self._link
            if link is not None and link.dead is not None:
                self._lost()
            self._moves.begin(self._at, link)
        for f in mine:
            f.out = self._moves.give(f.body, f.tries, f.fut, more=f is not mine[-1])
            f.fut = None

    async def _launch(self, f: _Flight) -> None:
        """Sends a batch on the producer's connection, or leaves it to the retries of settle."""
        c = self._c
        loop = asyncio.get_running_loop()
        self._shut = False
        node = c._from(self._home)
        # (with batches unanswered on its connection, open or not, leaving would let this one
        # overtake them: it moves once none is)
        waiting = any(x.fut is not None for x in self._flights)
        if self._link is not None and node != self._at and not waiting:
            self._link.close()
            self._link = None
        if self._link is None or self._link.dead is not None:
            node = self._at = self._at if waiting else node
            try:
                r, w = await c._dial(node, loop.time() + c.rpc_timeout)
            except Leader0Error:
                self._link = None
                return
            self._link = Link(r, w, c._addrs[node].text)
        try:
            f.fut = self._link.start(codec.K_APPEND, f.body)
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
        began = f.began = loop.time() if f.began is None else f.began  # (the batch's time, not this call's)
        if f.fut is not None and not c._follow.leads():
            await c._follow.learn(self.stream, self._at, f.fut)
        if f.out is None and c._follow.leads():
            self._move()
        if (o := f.out) is not None:
            await asyncio.wait({o.told}, timeout=max(f.deadline - loop.time(), 0))
            if f.out is not o:
                raise Closed("leader0: producer closed")
            if o.told.done():
                return await self._done(o.told.result())
            f.deadline = loop.time() + c.append_deadline  # (the home goes on sending it)
            raise StillInFlight(
                f"leader0: append outcome unknown so far, sent again: {f.tries.last or 'no answer'}",
                f.tries.unknown or o.flying > 0,
            )
        if f.fut is not None:
            # (it stays out if this wait is given up)
            await asyncio.wait({f.fut}, timeout=max(began + c.rpc_timeout - loop.time(), 0))
            try:
                kind, ack = f.fut.result()
            except (asyncio.InvalidStateError, Leader0Error):
                f.tries.last = Timeout(f"leader0: {c._addrs[self._home].text}: no ack in time")
                self._lost()
            else:
                f.fut = None
                f.tries.attempt += 1
                settled, out = c._settle(f.tries, None, kind, ack)
                if settled:
                    return await self._done(out)
        if loop.time() >= f.deadline:
            # (never answered on the window: unknown at its deadline, sent again by the next sync)
            f.deadline = loop.time() + c.append_deadline
            raise StillInFlight(f"leader0: append outcome unknown so far, sent again: {f.tries.last}", f.tries.unknown)
        node = c._from(self._home) if self._shut else c._after(self._home, self._at)
        out = await c._append_from(node, f.body, f.tries, f.deadline, self._home)
        if f.tries.expired:
            f.tries.expired = False
            f.deadline = loop.time() + c.append_deadline  # (its next try's)
            raise StillInFlight(f"leader0: append outcome unknown so far, sent again: {out}", f.tries.unknown)
        await self._done(out)

    async def _done(self, out: Leader0Error | None) -> None:
        if out is None:
            f = self._flights.pop(0)
            self._fl_bytes -= len(f.body)
            return
        # (every batch the window holds told so: past a refused batch of its epoch, stored or
        # not, none is read: Go's gate; the producer goes on in a new epoch, from 0)
        self._moves.end(None)
        self._flights.clear()
        self._fl_bytes = 0
        self._untold = out  # (the next call raises it, if this one is given up on meanwhile)
        await self._next_epoch(out)
        self._raise(out)

    def _raise(self, out: Leader0Error) -> NoReturn:
        self._untold = None
        raise out

    async def _next_epoch(self, out: Leader0Error) -> None:
        """The epoch past a refusal: the clock's, above its own (R9). Refused by a node's fence
        (``Rejected``: an epoch below its writer's newest there, which a producer whose clock is
        ahead of this one's may hold), also past the newest of its writer the stream's nodes
        that answer name (R18; the CursorBound model in crates/models/src/cursor.rs,
        NewestPlusOne): so too a Rejected after an attempt of unknown outcome (OutcomeUnknown
        to the caller, the fence the same). The node's refusal stays the fence: this only finds
        the way past it. The clock's epoch and 0 are taken before the nodes are asked: the
        window's batches are gone, and a lookup cancelled leaves no gap in the epoch it numbers."""
        reason = out.reason if isinstance(out, Refused) else out.refused if isinstance(out, OutcomeUnknown) else ""
        now, old = codec.epoch_now(), self._epoch
        self._epoch, self._next = codec.next_epoch(now, old, 0), 0
        if reason == "rejected":
            self._epoch = codec.next_epoch(now, old, await self._c._newest(self.stream, self.writer))
