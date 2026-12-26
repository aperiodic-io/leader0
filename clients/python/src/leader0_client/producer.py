"""The producer layer (clients/ARCHITECTURE.md): one writer log (stream, writer, epoch), its
events numbered; a batch's identity is (stream, writer, epoch, first_seq) and a retry carries its
very bytes (R1); a window of 128 batches out; outcomes told oldest first, the oldest unsettled
at its deadline StillInFlight and sent again, a refusal ending the epoch (R9), the producer going
on in a new one past the newest its writer's nodes fence below (R18)."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import TYPE_CHECKING

from . import codec
from .codec import Codec, EventIn
from .connection import Link
from .errors import (
    InvalidArgument,
    Leader0Error,
    OutcomeUnknown,
    Refused,
    StillInFlight,
    Timeout,
    TransportError,
)
from .mesh import Outgoing, Tries, settle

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
    out: Outgoing | None = None


class Producer:
    """One writer log of a stream (``Client.producer``): it numbers its events, sends each flush
    as a batch without waiting for its ack (up to 128 batches, 8 MiB, out at once on a
    connection of its own), and tells their outcomes oldest first. Not for concurrent use."""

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
        self._old: list[Link] = []  # those left, whose batches moved (mesh.Mesh._move)
        self._asked = False
        self._home = c.preferred(stream)
        self._at = self._home  # the node the connection is to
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
        # (behind a batch waiting for a send, none goes ahead of it on the window)
        if all(x.out is not None for x in self._flights[:-1]):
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
        for link in (self._link, *self._old):
            if link is not None:
                link.close()
        self._link, self._old = None, []
        for f in self._flights:
            if f.out is not None:
                self._forget(f)
                f.tries.unknown = True

    async def _home_once(self) -> None:
        """Once: the stream's nodes, and as many copies as they say, two at most. Without a dedup
        window a writer's log goes to a node of its own among them (xxh3 of stream NUL writer);
        with one, every writer's to the first, whose index meets each copy of an event."""
        if self._asked:
            return
        c = self._c
        its, total, dedup, ok = await c._readers(self.stream, c.preferred(self.stream))
        if total:  # (by whatever names; what a node said stands while none says)
            self._copies = min(total, 2)
        if not ok:
            return  # (asked again by the next flush)
        key = self.stream.encode() + b"\0" + self.writer.encode()
        self._home = its[0] if dedup or len(its) < 2 else its[codec.xxh3_64(key) % len(its)]
        self._asked = True

    def _lost(self) -> None:
        """The producer's connection gone: each batch waiting on it for its ack may be stored (it
        was sent), and is sent again alone, the same bytes."""
        if self._link is not None:
            self._link.close()
            self._link = None
        for f in self._flights:
            if f.out is not None and not f.out.done.done() and f.out.on <= {self._at}:
                self._forget(f)
                f.tries.unknown = True

    def _forget(self, f: _Flight) -> None:
        """Waits no more for what is out of ``f``."""
        if f.out is not None:
            f.out.done.cancel()
            self._c._out[f.out.home].pop(f.out, None)
            f.out = None

    async def _launch(self, f: _Flight) -> None:
        """Sends a batch on the producer's connection, or leaves it to the retries of settle."""
        c = self._c
        loop = asyncio.get_running_loop()
        node = c._from(self._home)
        # (with batches unanswered on its connection, open or not, leaving would let this one
        # overtake them: it moves once none is)
        waiting = any(x.out is not None and x.out.home == self._at for x in self._flights)
        if self._link is not None and node != self._at and not waiting:
            # (what moved off it may be answered there yet: whichever answer comes first counts)
            for old in self._old:
                old.close()
            self._old = [self._link]
            self._link = None
        if self._link is None or self._link.dead is not None:
            node = self._at = self._at if waiting else node
            try:
                r, w = await c._dial(node, loop.time() + c.rpc_timeout)
            except Leader0Error:
                self._link = None
                return
            self._link = Link(r, w, c._addrs[node].text)
        at = self._at
        try:
            fut = self._link.start(codec.K_APPEND, f.body)
            f.out = o = Outgoing(codec.K_APPEND, f.body)
            o.sent(at)
            c._watch(at, o)

            def answered(x: asyncio.Future[tuple[int, bytes]]) -> None:
                e = x.exception()
                if isinstance(e, Leader0Error):
                    o.take(at, e)
                else:
                    o.take(at, None, *x.result())

            fut.add_done_callback(answered)
            await asyncio.wait_for(self._link.w.drain(), c.rpc_timeout)
        except (TransportError, OSError, asyncio.TimeoutError):
            f.tries.unknown = True  # (some of it may have gone)
            self._forget(f)
            self._lost()

    async def _settle_oldest(self) -> None:
        """Settles the oldest batch: its ack, else its attempts alone from the next node, the
        same bytes, till its deadline (``appendQueued``)."""
        c = self._c
        loop = asyncio.get_running_loop()
        f = self._flights[0]
        sent_to = self._at
        if f.out is not None:
            await asyncio.wait({f.out.done}, timeout=c.rpc_timeout)
            sent_to = f.out.home
            if not f.out.done.done():
                f.tries.last = Timeout(f"leader0: {c._addrs[sent_to].text}: no ack in time")
                f.tries.unknown = True
                self._forget(f)
                self._lost()
            else:
                (a,) = f.out.done.result()
                self._forget(f)
                if a.err is not None and a.node == self._at:
                    self._lost()
                f.tries.attempt += 1
                f.tries.unknown = f.tries.unknown or a.doubt
                settled, out = settle(f.tries, a.err, a.kind, a.ack)
                if settled:
                    return await self._done(out)
        if loop.time() >= f.deadline:
            # (never answered on the window: unknown at its deadline, sent again by the next sync)
            f.deadline = loop.time() + c.append_deadline
            raise StillInFlight(f"leader0: append outcome unknown so far, sent again: {f.tries.last}", f.tries.unknown)
        out = await c._append_from(c._after(self._home, sent_to), f.body, f.tries, f.deadline, self._home)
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
        for f in self._flights:
            self._forget(f)
        self._flights.clear()
        self._fl_bytes = 0
        await self._next_epoch(out)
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
