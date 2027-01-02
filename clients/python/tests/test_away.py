"""Where appends go after a node did not settle one: on at the node that took it, the client's
first from then on."""

from __future__ import annotations

import asyncio
import functools

from leader0_client import BatchIn, codec
from leader0_client.codec import EventIn

from .fakenode import HANG, FakeNode, Reply, ack, acks_ok
from .test_client import client, run


def test_appends_go_on_at_the_node_that_took_the_last_one() -> None:
    """Why: a node cut off from its cluster, which its clients still reach, takes each append and
    answers nothing, or that it does not know, only after its timeout. Appends that begin at it
    must not each wait that out: the node that took one last takes the next (it answered the client
    last: every request's first), a producer's first too."""

    async def body(reply: Reply | str) -> None:
        def cut(node: FakeNode, kind: int, b: bytes) -> Reply | str:
            return reply

        ns = [await FakeNode(cut).start(), await FakeNode(acks_ok).start()]
        c = client(ns)
        stream = "s"
        for i in range(4):
            await c.append(stream, "w", 1, i, [EventIn(1, b"", b"x")])

        def appends() -> int:
            return len(ns[0].of(codec.K_APPEND)) + len(ns[0].of(codec.K_APPEND_MANY))

        assert appends() == 1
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


def test_a_producer_that_never_waits_is_not_slowed_to_one_batch_at_a_time() -> None:
    """Why: a producer flushing without waiting keeps batches unanswered all along. One its node
    says it does not know of must not make each later one wait to be settled alone."""

    async def body() -> None:
        ns = [await FakeNode(lambda n, k, b: [ack(3)] if k == codec.K_APPEND else acks_ok(n, k, b)).start()]
        ns.append(await FakeNode(acks_ok).start())
        c = client(ns)
        stream = "s"
        p = c.producer(stream, "p")
        for _ in range(200):
            p.send(1, b"", b"x")
            await p.flush()
        await asyncio.sleep(0.2)
        assert len(ns[0].of(codec.K_APPEND)) == 200
        await p.sync()
        await p.close()
        await c.close()
        for n in ns:
            await n.stop()

    run(body)
