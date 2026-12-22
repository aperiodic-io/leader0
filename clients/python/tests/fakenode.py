"""A fake node in the test's event loop (as clients/c/tests/test_client.c has them): it says hello
with a peer protocol, and answers each frame as its handler says: frames to write back with the
request's id, HANG (no answer) or CLOSE (the connection closed)."""

from __future__ import annotations

import asyncio
import struct
from collections.abc import Awaitable, Callable
from typing import Any

from leader0_client import codec
from leader0_client.errors import ProtocolError

HANG = "hang"
CLOSE = "close"
Reply = list[tuple[int, bytes]] | str
Handler = Callable[["FakeNode", int, bytes], Reply | Awaitable[Reply]]


def ack(status: int = 0, copies: int = 2) -> tuple[int, bytes]:
    """An ack as a node of peer protocol 12 sends it: held by nodes 1 and 40."""
    return codec.K_ACK, struct.pack("<BBIHII", 0x80 | status, copies, 0, 2, 1, 40)


def old_ack(status: int = 0, copies: int = 2) -> tuple[int, bytes]:
    """An ack as a node before peer protocol 12 sends it: held by nodes 0 and 1."""
    return codec.K_ACK, bytes([status, copies, 3]) + bytes(7)


def ctl(v: Any) -> tuple[int, bytes]:
    return codec.K_CONTROL_RESP, codec.dumps(v)


def owner(head: Any, tail: bytes = b"") -> tuple[int, bytes]:
    h = codec.dumps(head)
    return codec.K_OWNER, struct.pack("<I", len(h)) + h + tail


def acks_ok(node: FakeNode, kind: int, body: bytes) -> Reply:
    if kind == codec.K_CONTROL:
        return [ctl({"op": "nodes", "nodes": []})]
    if kind == codec.K_APPEND_MANY:
        n, at = 0, 0
        while at + 4 <= len(body):
            at += 4 + int.from_bytes(body[at : at + 4], "little")
            n += 1
        return [(codec.K_ACK, b"".join(ack()[1] for _ in range(n)))]
    return [ack()]


class FakeNode:
    def __init__(self, handler: Handler = acks_ok, proto: int = codec.PEER_PROTOCOL) -> None:
        self.handler = handler
        self.proto = proto  # (0: the hello closes the connection; -1: an error frame)
        self.frames: list[tuple[int, bytes]] = []
        self.state: Any = None
        self.server: asyncio.base_events.Server | None = None
        self.addr = ""
        self.conns: list[asyncio.StreamWriter] = []

    async def start(self) -> FakeNode:
        self.server = await asyncio.start_server(self._serve, "127.0.0.1", 0)
        port = self.server.sockets[0].getsockname()[1]
        self.addr = f"tcp://127.0.0.1:{port}"
        return self

    async def stop(self) -> None:
        for w in self.conns:
            w.close()
        if self.server:
            self.server.close()
        await asyncio.sleep(0.05)  # (the client's readers see the connections end)

    async def drop_conns(self) -> None:
        """Ends every connection open to it, as a node that dies does (its listener stays)."""
        for w in self.conns:
            w.close()
        self.conns.clear()
        await asyncio.sleep(0.01)  # (the client's readers see the connections end)

    def of(self, kind: int) -> list[bytes]:
        return [b for k, b in self.frames if k == kind]

    async def _serve(self, r: asyncio.StreamReader, w: asyncio.StreamWriter) -> None:
        self.conns.append(w)
        try:
            while True:
                kind, rid, n = codec.frame_header(await r.readexactly(13))
                body = await r.readexactly(n)
                if kind == codec.K_HELLO:
                    if self.proto == 0:
                        break
                    if self.proto < 0:
                        w.write(codec.encode_frame(codec.K_ERROR, rid, b"bad token"))
                        continue
                    w.write(codec.encode_frame(codec.K_ACK, rid, struct.pack("<I", self.proto)))
                    continue
                self.frames.append((kind, body))
                res = self.handler(self, kind, body)
                out: Reply = res if isinstance(res, (list, str)) else await res
                if isinstance(out, str):
                    if out == CLOSE:
                        break
                    continue  # (HANG)
                for k, b in out:
                    if k == -1:  # (a frame for another request first)
                        w.write(codec.encode_frame(codec.K_ACK, rid + 1000, b))
                        continue
                    w.write(codec.encode_frame(k, rid, b))
                await w.drain()
        except (asyncio.IncompleteReadError, ConnectionError, ProtocolError):
            pass
        finally:
            w.close()


async def nodes(n: int, handler: Handler = acks_ok) -> list[FakeNode]:
    return [await FakeNode(handler).start() for _ in range(n)]
