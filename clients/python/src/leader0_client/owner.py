"""The owner layer (clients/ARCHITECTURE.md): an owned stream's owner, claimed at an epoch on the
node that runs it; an append with the number it expects; one its node took and did not answer
is OutcomeUnknown, and the owner takes no other till claimed again (R7); one that reached no
node is NotSent and does not stop it (R8)."""

from __future__ import annotations

import contextlib
from collections.abc import Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from . import codec
from .codec import Event, EventIn
from .errors import (
    InvalidArgument,
    Leader0Error,
    NotSent,
    OutcomeUnknown,
    OwnerAnswer,
    OwnerRefused,
    ProtocolError,
)

if TYPE_CHECKING:
    from .mesh import Mesh


OWNER_WRITER = "__owner"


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


class Owner:
    """An owned stream's owner at one epoch, on the node that runs it (``Client.own``): one owner
    a stream numbers its events densely, and one that takes over fences the one before. Not for
    concurrent use.

    An append refused (:class:`OwnerRefused`, :class:`OwnerAnswer`) stored nothing. An append its
    node took and did not answer, or answered unknown, is :class:`OutcomeUnknown`, as every append
    of the owner after it: take over again, and read (darkfiber#965). One that reached no node
    (:class:`NotSent`) did nothing."""

    def __init__(self, c: Mesh, node: int, stream: str, epoch: int, length: int, ckpt: int | None) -> None:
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
        b = codec.encode_batch(self.stream, OWNER_WRITER, self._epoch, self._len, events)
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
        if h["is"] != "stored" or not codec.is_u64(h.get("seq")):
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
            p = codec.encode_control_event(codec.ControlEvent("checkpoint", state=state))
        except (TypeError, ValueError):
            raise InvalidArgument("leader0: a checkpoint's state is a JSON value") from None
        return await self._append([EventIn(time_us, b"", p)], True)

    async def handoff(self, time_us: int, to: str, note: str) -> int:
        """Appends a handoff to ``to`` with ``note`` (advisory: it fences no one). Its number."""
        p = codec.encode_control_event(codec.ControlEvent("handoff", from_epoch=self._epoch, to=to, note=note))
        return await self._append([EventIn(time_us, b"", p)], False)

    async def read(self, from_seq: int = 0, max_bytes: int = 1 << 20) -> list[Event]:
        """The log's events from sequence number ``from_seq``, about ``max_bytes`` of them at most."""
        _, h, tail = await self._c._owner(self._node, self._head("read", **{"from": from_seq, "max_bytes": max_bytes}))
        if h["is"] != "events":
            raise ProtocolError("leader0: unexpected answer to an owner's read")
        return codec.decode_batch(tail).events if tail else []  # (one batch, raw: crates/node/src/owner.rs)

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
        if not (isinstance(ck, list) and len(ck) == 2 and codec.is_u64(ck[0])):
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
            and codec.is_u64(h[0])
            and codec.is_u64(h[1])
            and isinstance(h[2], str)
            and isinstance(h[3], str)
        ):
            raise ProtocolError("leader0: an owner's handoff that does not read")
        return Handoff(int(h[0]), int(h[1]), h[2], h[3])
