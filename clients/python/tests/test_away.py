"""Where appends go after a node did not settle one."""

from __future__ import annotations

import functools

from leader0_client import BatchIn, codec
from leader0_client.codec import EventIn

from .fakenode import HANG, FakeNode, Reply, ack, acks_ok
from .test_client import client, run


def test_appends_go_on_at_the_node_that_took_the_last_one() -> None:
    """Why: a node cut off from its cluster, which its clients still reach, takes each append and
    answers nothing, or that it does not know, only after its timeout. Appends that begin at it
    must not each wait that out: the node that took one last takes the next."""

    async def body(reply: Reply | str) -> None:
        import asyncio

        def cut(node: FakeNode, kind: int, b: bytes) -> Reply | str:
            return reply

        ns = [await FakeNode(cut).start(), await FakeNode(acks_ok).start()]
        c = client(ns)
        stream = next(s for s in "abcdefgh" if c.preferred(s) == 0)
        loop = asyncio.get_running_loop()
        for i in range(4):
            at = loop.time()
            await c.append(stream, "w", 1, i, [EventIn(1, b"", b"x")])
            assert i == 0 or loop.time() - at < 0.1, f"append {i}"

        def appends() -> int:
            return len(ns[0].of(codec.K_APPEND)) + len(ns[0].of(codec.K_APPEND_MANY))

        sent = appends()
        many = await c.append_many([BatchIn(stream, "w", 1, 4, [EventIn(1, b"", b"x")])])
        assert many == [None] and appends() == sent, "a frame too"
        p = c.producer(stream, "p")
        for _ in range(2):
            p.send(1, b"", b"x")
            await p.sync()
        assert appends() == sent, "a producer too"
        await c.close()
        for n in ns:
            await n.stop()

    for reply in (HANG, [ack(3)]):
        run(functools.partial(body, reply))
