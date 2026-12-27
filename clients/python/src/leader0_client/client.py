"""The client: the mesh with every layer's calls on it (clients/ARCHITECTURE.md). Appends and
producers, readers, tails and follows, streams, deletes and owners."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from dataclasses import dataclass
from types import TracebackType
from typing import Any

from . import codec as _codec
from .codec import Codec, Cursor, EventIn
from .errors import (
    Closed,
    InvalidArgument,
    Leader0Error,
    NotSent,
    OldProtocol,
    OutcomeUnknown,
    OwnerRefused,
    ProtocolError,
    RemoteError,
    TransportError,
)
from .mesh import Mesh, Tries
from .owner import Owner
from .producer import Producer
from .reader import Consumer, Follow, Start, Tail


@dataclass(frozen=True)
class BatchIn:
    """One batch of :meth:`Client.append_many`: its identity and its events."""

    stream: str
    writer: str
    epoch: int
    first_seq: int
    events: Sequence[EventIn]


class Client(Mesh):
    """A client of the nodes at ``nodes`` (``tcp://host:port``, or ``tls://host:port``),
    presenting ``token``. It dials nothing yet. Use it in one event loop.

    ``rpc_timeout``: how long a request waits for its node's answer, and a dial for its node (s).
    ``append_deadline``: how long an append is tried on the nodes in turn before its outcome is
    unknown (s). ``ca_file`` / ``ssl_context``: what a ``tls://`` node's certificate is checked
    against (default: the system's CAs); ``server_name``: the name it is checked for (default: the
    address's host)."""

    async def __aenter__(self) -> Client:
        return self

    async def __aexit__(self, t: type[BaseException] | None, v: BaseException | None, tb: TracebackType | None) -> None:
        await self.close()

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
        b = _codec.encode_batch(stream, writer, epoch, first_seq, events, codec)
        t = Tries()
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
        tries = [Tries() for _ in batches]
        done = [False] * len(batches)
        for i, b in enumerate(batches):
            try:
                bodies[i] = bytes([cp]) + _codec.encode_batch(b.stream, b.writer, b.epoch, b.first_seq, b.events, codec)
            except Leader0Error as e:
                out[i], done[i] = e, True
        sent_to: dict[int, int] = {}
        # each preferred node's batches in frames of at most MAX_PARTS_PER_FRAME and of its bytes:
        # an ack each, in order (crates/models/src/append_many.rs)
        for node in range(n):
            mine = [i for i, b in enumerate(batches) if not done[i] and self.preferred(b.stream) == node]
            to = self._from(node)
            while mine:
                parts: list[int] = []
                size = 0
                while mine and len(parts) < _codec.MAX_PARTS_PER_FRAME:
                    if parts and size + 4 + len(bodies[mine[0]]) > _codec.MAX_FRAME_BYTES - 1024:
                        break
                    size += 4 + len(bodies[mine[0]])
                    parts.append(mine.pop(0))
                one = len(parts) == 1
                acks: list[bytes] = []
                err: Leader0Error | None = None
                try:
                    if one:
                        kind, resp = await self._call(to, _codec.K_APPEND, bodies[parts[0]])
                        acks = [resp]
                    else:
                        kind, resp = await self._call(
                            to, _codec.K_APPEND_MANY, _codec.append_many_body(bodies[i] for i in parts)
                        )
                        if kind != _codec.K_ACK:
                            raise ProtocolError(f"leader0: an answer of kind {kind} to appends")
                        acks = _codec.split_acks(resp, len(parts))
                except Leader0Error as e:
                    err, kind = e, 0
                for j, i in enumerate(parts):
                    tries[i].attempt = 1
                    sent_to[i] = to
                    if err is not None:
                        done[i], out[i] = self._settle(tries[i], err)
                    else:
                        done[i], out[i] = self._settle(tries[i], None, kind, acks[j])
        # what did not settle there, alone, from the next node: the logs as the caller first
        # names them, each in sequence order, for one behind another of its log is acked only
        # once that one is stored
        first: dict[tuple[str, str, int], int] = {}
        for i, b in enumerate(batches):
            first.setdefault((b.stream, b.writer, b.epoch), i)

        def place(i: int) -> tuple[int, int]:
            b = batches[i]
            return first[b.stream, b.writer, b.epoch], b.first_seq

        for i in sorted((i for i in range(len(batches)) if not done[i]), key=place):
            home = self.preferred(batches[i].stream)
            out[i] = await self._append_from(self._after(home, sent_to[i]), bodies[i], tries[i], deadline, home)
        return out

    def producer(self, stream: str, writer: str, *, epoch: int | None = None, next_seq: int = 0) -> Producer:
        """A producer: one writer log of a stream, at a new epoch (the clock in ns, above every
        one this process took) numbering its events from 0, or at ``epoch`` from ``next_seq``."""
        return Producer(self, stream, writer, _codec.epoch_now() if epoch is None else epoch, next_seq)

    async def position(self, stream: str, group: str) -> Cursor | None:
        """A group's committed position on a stream: None if none. It is read from the nodes this
        client was given, not the stream's: give it every node."""
        return (await self._position(stream, group))[0]

    async def rewind(self, stream: str, group: str, cursor: Cursor | None) -> None:
        """Takes a group back to ``cursor`` on purpose (None: the start), as a commit of its next
        generation, which every node keeps over any of the one before."""
        _, g = await self._position(stream, group)
        await self._commit(self.preferred(stream), stream, group, cursor or Cursor(), g + 1)

    async def consumer(
        self, stream: str, group: str | None = None, start: Start = Start.BEGINNING, *, time_ms: int = 0
    ) -> Consumer:
        """A reader of ``stream`` for ``group`` (None: none, it commits nowhere) from ``start``."""
        _codec.check_name(stream)
        r = Consumer(self, stream, None, group)
        if start in (Start.COMMITTED_OR_BEGINNING, Start.COMMITTED_OR_END):
            if group is None:
                raise InvalidArgument("leader0: a committed position needs a group")
            cur, r._gen = await self._position(stream, group)
            if cur is not None:
                r._cursor = cur
            elif start == Start.COMMITTED_OR_END:
                r._cursor = await self._cursor_at(stream, _codec.U64)
        elif start == Start.END:
            r._cursor = await self._cursor_at(stream, _codec.U64)
        elif start == Start.TIME:
            r._cursor = await self._cursor_at(stream, time_ms)
        return r

    def consumer_at(self, stream: str, cursor: Cursor | None) -> Consumer:
        """A reader from a cursor the caller kept (None: the beginning); it has no group."""
        _codec.check_name(stream)
        return Consumer(self, stream, cursor, None)

    async def tail(self, stream: str, cursor: Cursor | None = None) -> Tail:
        """A live feed of one stream from a cursor (None: the stream's start), on a connection of
        its own: on the stream's preferred node or the next that takes it."""
        _codec.check_name(stream)
        t = Tail(self, stream, cursor.copy() if cursor else Cursor())
        await t._open()
        return t

    async def follow(self, streams: Sequence[str]) -> Follow:
        """A live feed of a set of streams (Go's Follow, Rust's subscribe_many): a part on each
        stream's preferred node (or the next that takes it), merged here. A feed has no position:
        one opened again starts from now. Events of one stream come in order; of two, in none."""
        for s in streams:
            _codec.check_name(s)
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

    async def latest(self, stream: str) -> list[tuple[bytes, bytes]]:
        """A compacted stream's newest value of every key, by key, merged from enough of its nodes."""
        its, total, _, _ = await self._readers(stream, self.preferred(stream))
        its, need, short = self._quorum(its, total)
        req = _codec.ctl_stream("latest", stream)
        docs: list[dict[str, Any]] = []
        for i in its:
            if len(docs) >= need:
                break
            try:
                kind, b = await self._call(i, _codec.K_CONTROL, req)
                d = _codec.parse_json(b) if kind == _codec.K_CONTROL_RESP else None
            except Closed:
                raise
            except Leader0Error:
                continue
            if isinstance(d, dict) and d.get("op") == "latest":
                docs.append(d)
        if len(docs) < need:
            raise TransportError(
                f"leader0: {len(docs)} of the {need} nodes needed answered for latest of {stream}{short}"
            )
        return _codec.merge_latest(docs)

    async def streams(self, prefix: str = "") -> list[str]:
        """The names of the streams with ``prefix`` that hold something, in order."""
        names: list[str] = []
        after = ""
        while True:
            _, d = await self._control(0, _codec.ctl_streams(prefix, after, 1000))
            ns = d.get("names")
            if d.get("op") != "streams" or not isinstance(ns, list) or not all(isinstance(x, str) for x in ns):
                raise ProtocolError("leader0: unexpected answer to streams")
            names += ns
            if d.get("more") is not True or not ns:
                return names
            after = ns[-1]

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
        req = _codec.ctl_stream("delete", stream)
        err: Leader0Error = NotSent("leader0: no node")
        for k in range(n):
            # (a node that cannot be dialled was sent nothing: the next is, as Rust's
            # MeshClient::once; one sent it and not answering may have applied it, and no other is)
            try:
                kind, b = await self._call((node + k) % n, _codec.K_CONTROL, req)
            except NotSent as e:
                err = e
                continue
            except (RemoteError, OldProtocol):
                raise
            except Closed as e:
                if not e.sent:
                    raise
                err = e
                break
            except Leader0Error as e:
                err = e
                break
            if kind != _codec.K_CONTROL_RESP:
                raise ProtocolError(f"leader0: an answer of frame kind {kind} to a delete")
            return self._deleted_epoch(_codec.parse_json(b) or {})
        if isinstance(err, NotSent):
            raise err
        if before is not None:
            try:
                now = await self._floor_at(node + 1, stream)
                if now > before:
                    return now
            except Leader0Error:
                pass
        raise OutcomeUnknown(
            f"leader0: delete of {stream}: {err}; the stream was deleted below {before} before: "
            "once deleted_below is above that, the delete took effect"
        )

    async def takeover(self, stream: str, epoch: int) -> Owner:
        """Takes the stream over at ``epoch``, above every owner before it, on the node that runs
        it: a majority of its nodes promise. :class:`OwnerRefused` "fenced" if a majority promised
        a newer owner, "deleted" if the stream is deleted below epoch."""
        _codec.check_name(stream)
        node, h, _ = await self._owner(self.preferred(stream), {"op": "claim", "stream": stream, "epoch": epoch})
        ck = h.get("ckpt")
        if h["is"] != "claimed" or not _codec.is_u64(h.get("len")) or not (ck is None or _codec.is_u64(ck)):
            raise ProtocolError("leader0: unexpected answer to a claim")
        return Owner(self, node, stream, epoch, h["len"], ck)

    async def own(self, stream: str) -> Owner:
        """Takes the stream over at a new epoch (the clock in ns, above every one this process
        took). A claim no node answered (its node gone mid-claim) is claimed again, newer: a newer
        claim fences whatever the lost one did (crates/models/src/owner_rpc.rs, Claim), so a retry is
        at ``max(clock, epoch + 1)``. A claim refused "fenced" at ``f`` is claimed again, once, at
        ``max(clock, f + 1)``, whoever the fence is of: the later claim takes the stream over, as
        any takeover does (the OwnedClockAhead model in crates/models/src/owned.rs, past_fence);
        a second refusal is the answer. An answer that names a fence below the epoch claimed (a
        node does not say it) is not claimed past."""
        left, fenced = len(self._addrs), False
        epoch = _codec.epoch_now()
        while True:
            try:
                return await self.takeover(stream, epoch)
            except TransportError:
                left -= 1
                if left == 0:
                    raise
                epoch = min(max(_codec.epoch_now(), epoch + 1), _codec.U64)
            except OwnerRefused as e:
                if fenced or e.reason != "fenced" or e.epoch < epoch:
                    raise
                fenced = True
                epoch = _codec.next_epoch(_codec.epoch_now(), 0, e.epoch)
