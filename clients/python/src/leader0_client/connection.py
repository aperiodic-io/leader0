"""The connection layer (clients/ARCHITECTURE.md): one socket to one node, TCP or TLS; its frames
read and written; requests matched to their answers by request id; a live feed's frames queued.
The hello is the mesh's dial (mesh.Mesh._dial): its failures are NotSent."""

from __future__ import annotations

import asyncio
import contextlib
from dataclasses import dataclass
from typing import Any, TypeVar

from . import codec
from .errors import (
    InvalidArgument,
    Leader0Error,
    ProtocolError,
    TransportError,
)

T = TypeVar("T")


def text(b: bytes) -> str:
    return bytes(b[:200]).decode(errors="replace")


@dataclass(frozen=True)
class Addr:
    text: str
    tls: bool
    host: str
    port: int


def split_addr(a: str) -> Addr:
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
    return Addr(a, a.startswith("tls://"), host, int(port))


async def read_frame(r: asyncio.StreamReader) -> tuple[int, int, bytes]:
    kind, rid, n = codec.frame_header(await r.readexactly(13))
    return kind, rid, await r.readexactly(n)


def close_writer(w: asyncio.StreamWriter) -> None:
    with contextlib.suppress(Exception):
        w.close()


class Request(asyncio.Future[tuple[int, bytes]]):
    """A request's answer, once it is read, and the connection it was sent on."""

    rid: int
    link: Link


async def within(f: asyncio.Future[T], timeout: float) -> T:
    """``f``'s result; a timeout only once what had come for it by then is read: a process that did
    no work for a while finds its timers over and the answers in the socket."""
    try:
        await asyncio.wait({f}, timeout=timeout)
        if not f.done():
            raise asyncio.TimeoutError
        return f.result()
    finally:
        f.cancel()


class Link:
    """A connection after its hello, its answers matched to its requests by id by a reader task."""

    def __init__(self, r: asyncio.StreamReader, w: asyncio.StreamWriter, name: str) -> None:
        self.r, self.w, self.name = r, w, name
        self.next_id = 2  # (1: the hello's)
        self.pending: dict[int, Request] = {}
        self.dead: Leader0Error | None = None
        self.heard = 0  # the frames read of it
        self.left = False  # no new request is sent on it: it closes once none waits
        self.task = asyncio.get_running_loop().create_task(self._read())

    async def _read(self) -> None:
        try:
            while True:
                kind, rid, body = await read_frame(self.r)
                self.heard += 1
                f = self.pending.pop(rid, None)  # (an answer to a request given up on: skipped)
                if f is not None and not f.done():
                    f.set_result((kind, body))
                if self.left:
                    self.leave()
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
        close_writer(self.w)

    def close(self) -> None:
        self.task.cancel()
        self.fail(TransportError(f"leader0: {self.name}: connection closed"))

    def forget(self, f: Request) -> None:
        """Waits no more for a request's answer; the connection stays."""
        self.pending.pop(f.rid, None)
        f.cancel()
        if self.left:
            self.leave()

    def leave(self) -> None:
        """Has it closed once no request waits on it."""
        self.left = True
        if not self.pending and self.dead is None:
            self.w.transport.abort()  # (a frozen node never reads what waits to be written)
            self.close()

    def start(self, kind: int, body: bytes) -> Request:
        """Writes a request: its answer's future."""
        if self.dead is not None:
            raise self.dead
        f = Request(loop=asyncio.get_running_loop())
        f.rid, f.link = self.next_id, self
        self.next_id += 1
        self.pending[f.rid] = f
        self.w.write(codec.encode_frame(kind, f.rid, body))
        return f


Item = tuple[int, int, bytes] | Leader0Error


async def pump(r: asyncio.StreamReader, q: asyncio.Queue[Any], tag: Any, why: str) -> None:
    """Reads frames into q (each with tag), then the connection's end as an error."""
    try:
        while True:
            q.put_nowait((tag, await read_frame(r)))
    except (asyncio.IncompleteReadError, OSError, ProtocolError):
        q.put_nowait((tag, TransportError(why)))
